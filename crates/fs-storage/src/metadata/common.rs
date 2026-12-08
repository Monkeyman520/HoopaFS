use fs_core::{
    BlobId, BlobState, BranchEpoch, BranchId, BranchMeta, ChangeFeedEntry, ChangeSummary,
    CommitId, CommitNode, CommitOutcome, CommitTreeExport, Dentry, DurabilityMode,
    ExportedDentryRecord, FsError, FsResult, Generation, InodeId, InodeMeta, LogicalLineageId,
    MergeSessionId, MetaOp, MetadataMemoryStats, MutationPlan, NodeKind, ObjectRecord, OperationId,
    PoolId, ROOT_INODE_ID, ReadCheck, ReaddirCookie, ReaddirPage, RetentionRoots, SnapshotId,
    FencingToken, LeaseId, LeaseRecord, ShardMapSnapshot, SnapshotMeta, StagedMergeSession,
    StagedMergeStatus, SyncAnchor, VolumeId,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

const MAX_KEYS: usize = 31;
pub const CHANGE_FEED_CAPACITY: usize = 512;
pub const OP_CACHE_CAPACITY: usize = 4096;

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

/// Structural-sharing `Arc` path-copied persistent B-Tree (Route D, ADR-0008).
#[derive(Debug, Clone)]
pub struct PersistentBTree<K, V> {
    root: Arc<PNode<K, V>>,
    len: usize,
}

impl<K: Ord + Clone, V: Clone> Default for PersistentBTree<K, V> {
    fn default() -> Self {
        Self::new()
    }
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

    pub fn is_empty(&self) -> bool {
        self.len == 0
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

    pub fn iter_all(&self, mut on_kv: impl FnMut(&K, &V)) {
        Self::iter_rec(&self.root, &mut on_kv);
    }

    fn iter_rec(node: &PNode<K, V>, on_kv: &mut impl FnMut(&K, &V)) {
        match node {
            PNode::Leaf { entries } => {
                for (k, v) in entries {
                    on_kv(k, v);
                }
            }
            PNode::Internal { children, .. } => {
                for c in children {
                    Self::iter_rec(c, on_kv);
                }
            }
        }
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
                        Res::Single(c, inserted) => {
                            let mut next_children = children.clone();
                            next_children[idx] = c;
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
                            next_keys.insert(idx, sep);
                            next_children[idx] = l;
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
                                let up_key = next_keys[mid].clone();
                                let right_keys = next_keys.split_off(mid + 1);
                                next_keys.pop();
                                let right_children = next_children.split_off(mid + 1);
                                Res::Split(
                                    Arc::new(PNode::Internal {
                                        keys: next_keys,
                                        children: next_children,
                                    }),
                                    up_key,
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
            Res::Single(root, ins) => Self {
                root,
                len: self.len + usize::from(ins),
            },
            Res::Split(l, sep, r, ins) => Self {
                root: Arc::new(PNode::Internal {
                    keys: vec![sep],
                    children: vec![l, r],
                }),
                len: self.len + usize::from(ins),
            },
        }
    }

    pub fn remove(&self, key: &K) -> Self {
        fn rec<K: Ord + Clone, V: Clone>(node: &PNode<K, V>, key: &K) -> (Arc<PNode<K, V>>, bool) {
            match node {
                PNode::Leaf { entries } => {
                    if let Ok(i) = entries.binary_search_by(|(k, _)| k.cmp(key)) {
                        let mut next = entries.clone();
                        next.remove(i);
                        (Arc::new(PNode::Leaf { entries: next }), true)
                    } else {
                        (
                            Arc::new(PNode::Leaf {
                                entries: entries.clone(),
                            }),
                            false,
                        )
                    }
                }
                PNode::Internal { keys, children } => {
                    let idx = match keys.binary_search(key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    let (new_child, removed) = rec(&children[idx], key);
                    if !removed {
                        return (
                            Arc::new(PNode::Internal {
                                keys: keys.clone(),
                                children: children.clone(),
                            }),
                            false,
                        );
                    }
                    let mut next_children = children.clone();
                    next_children[idx] = new_child;
                    (
                        Arc::new(PNode::Internal {
                            keys: keys.clone(),
                            children: next_children,
                        }),
                        true,
                    )
                }
            }
        }
        let (root, removed) = rec(&self.root, key);
        Self {
            root,
            len: self.len - usize::from(removed),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BranchTreeState {
    pub meta: BranchMeta,
    pub inodes: PersistentBTree<u64, InodeMeta>,
    pub dentries: PersistentBTree<(u64, String), u64>,
}

#[derive(Debug, Clone)]
pub struct CommitTreeSnapshot {
    pub node: CommitNode,
    pub inodes: PersistentBTree<u64, InodeMeta>,
    pub dentries: PersistentBTree<(u64, String), u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BranchFeedState {
    pub entries: VecDeque<ChangeFeedEntry>,
    pub resync_before_seq: u64,
    pub oldest_retained_seq: u64,
}

#[derive(Debug, Clone)]
pub struct EphemeralView {
    pub branch_id: BranchId,
    pub active_rev: u64,
    pub inodes: PersistentBTree<u64, InodeMeta>,
    pub dentries: PersistentBTree<(u64, String), u64>,
}

#[derive(Debug, Clone)]
pub struct MetadataCoreState {
    pub pool_id: PoolId,
    pub volumes: HashMap<VolumeId, CommitId>,
    pub branches: HashMap<BranchId, BranchTreeState>,
    pub commits: HashMap<CommitId, CommitTreeSnapshot>,
    pub snapshots: HashMap<SnapshotId, SnapshotMeta>,
    pub sync_anchors: HashMap<u64, SyncAnchor>,
    pub objects: HashMap<BlobId, ObjectRecord>,
    pub feeds: HashMap<BranchId, BranchFeedState>,
    pub op_cache: HashMap<OperationId, ([u8; 32], CommitOutcome)>,
    pub op_order: VecDeque<OperationId>,
    pub ephemeral_views: HashMap<u64, EphemeralView>,
    pub merge_sessions: HashMap<MergeSessionId, StagedMergeSession>,
    pub leases: BTreeMap<BranchId, LeaseRecord>,
    pub max_fencing_token: u64,
    pub shard_map: Option<ShardMapSnapshot>,
    pub next_id: u64,
    pub durable_rev: u64,
    pub feed_seq: u64,
    pub next_view_id: u64,
}

impl MetadataCoreState {
    pub fn new(pool_id: PoolId) -> Self {
        Self {
            pool_id,
            volumes: HashMap::new(),
            branches: HashMap::new(),
            commits: HashMap::new(),
            snapshots: HashMap::new(),
            sync_anchors: HashMap::new(),
            objects: HashMap::new(),
            feeds: HashMap::new(),
            op_cache: HashMap::new(),
            op_order: VecDeque::new(),
            ephemeral_views: HashMap::new(),
            merge_sessions: HashMap::new(),
            next_id: 100,
            durable_rev: 0,
            feed_seq: 0,
            next_view_id: 1,
            leases: BTreeMap::new(),
            max_fencing_token: 0,
            shard_map: None,
        }
    }

    pub fn alloc_id(&mut self, count: u64) -> u64 {
        let base = self.next_id;
        self.next_id = self.next_id.saturating_add(count.max(1));
        base
    }

    pub fn set_shard_namespace(&mut self, shard_id: u64) {
        if shard_id > 0 {
            let base = (shard_id << 40) | 1;
            if self.next_id < base {
                self.next_id = base;
            }
        }
    }

    pub fn init_volume(
        &mut self,
        volume_id: VolumeId,
        root_mode: u32,
        now_ns: u64,
    ) -> FsResult<(BranchId, CommitId)> {
        if self.volumes.contains_key(&volume_id) {
            return Err(FsError::AlreadyExists);
        }
        let branch_id = BranchId(self.alloc_id(1));
        let commit_id = CommitId(self.alloc_id(1));
        let lineage_id = LogicalLineageId((self.pool_id.0 << 40) | self.alloc_id(1));

        let root = InodeMeta::new_dir(ROOT_INODE_ID, Generation(1), root_mode, now_ns);
        let inodes = PersistentBTree::new().insert(ROOT_INODE_ID.0, root);
        let dentries = PersistentBTree::new();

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
        let branch_meta = BranchMeta {
            id: branch_id,
            volume_id,
            name: "main".into(),
            head_commit: commit_id,
            base_commit: None,
            epoch: BranchEpoch(1),
            active_rev: 1,
            durable_rev: 0,
            created_ns: now_ns,
        };

        self.volumes.insert(volume_id, commit_id);
        self.commits.insert(
            commit_id,
            CommitTreeSnapshot {
                node: commit_node,
                inodes: inodes.clone(),
                dentries: dentries.clone(),
            },
        );
        self.branches.insert(
            branch_id,
            BranchTreeState {
                meta: branch_meta,
                inodes,
                dentries,
            },
        );
        self.feeds.insert(branch_id, BranchFeedState::default());
        Ok((branch_id, commit_id))
    }

    pub fn lookup_operation(
        &self,
        op_id: OperationId,
        payload_digest: [u8; 32],
    ) -> FsResult<Option<CommitOutcome>> {
        if let Some((stored_digest, outcome)) = self.op_cache.get(&op_id) {
            if *stored_digest != payload_digest {
                return Err(FsError::OperationDigestMismatch(op_id));
            }
            return Ok(Some(outcome.clone()));
        }
        Ok(None)
    }

    pub fn record_op_outcome(
        &mut self,
        op_id: OperationId,
        payload_digest: [u8; 32],
        outcome: CommitOutcome,
    ) {
        if !self.op_cache.contains_key(&op_id) {
            if self.op_order.len() >= OP_CACHE_CAPACITY {
                if let Some(old) = self.op_order.pop_front() {
                    self.op_cache.remove(&old);
                }
            }
            self.op_order.push_back(op_id);
        }
        self.op_cache.insert(op_id, (payload_digest, outcome));
    }

    pub fn validate_plan(&self, plan: &MutationPlan) -> FsResult<()> {
        let branch = self
            .branches
            .get(&plan.branch_id)
            .ok_or(FsError::NotFound)?;

        if branch.meta.epoch != plan.expected_epoch {
            return Err(FsError::StaleEpoch);
        }

        for check in &plan.checks {
            match check {
                ReadCheck::BranchEpochMatches(bid, exp) => {
                    let b = self.branches.get(bid).ok_or(FsError::NotFound)?;
                    if b.meta.epoch != *exp {
                        return Err(FsError::StaleEpoch);
                    }
                }
                ReadCheck::InodeExists(ino, expected_gen) => {
                    let meta = branch.inodes.get(&ino.0).ok_or(FsError::NotFound)?;
                    if let Some(g) = expected_gen {
                        if meta.gen != *g {
                            return Err(FsError::Conflict("inode generation changed".into()));
                        }
                    }
                }
                ReadCheck::InodeContentRev(ino, expected_rev) => {
                    let meta = branch.inodes.get(&ino.0).ok_or(FsError::NotFound)?;
                    if meta.content_rev != *expected_rev {
                        return Err(FsError::Conflict("inode content_rev changed".into()));
                    }
                }
                ReadCheck::DentryExists(parent, name, expected_target) => {
                    let got = branch
                        .dentries
                        .get(&(parent.0, name.clone()))
                        .ok_or(FsError::NotFound)?;
                    if *got != expected_target.0 {
                        return Err(FsError::Conflict("dentry target changed".into()));
                    }
                }
                ReadCheck::DentryAbsent(parent, name) => {
                    if branch.dentries.get(&(parent.0, name.clone())).is_some() {
                        return Err(FsError::AlreadyExists);
                    }
                }
                ReadCheck::DirEmpty(dir) => {
                    let meta = branch.inodes.get(&dir.0).ok_or(FsError::NotFound)?;
                    if meta.kind != NodeKind::Dir {
                        return Err(FsError::NotADirectory);
                    }
                    let mut has_child = false;
                    branch
                        .dentries
                        .range_from(&(dir.0, String::new()), |(p, _), _| {
                            if *p == dir.0 {
                                has_child = true;
                                false
                            } else {
                                false
                            }
                        });
                    if has_child {
                        return Err(FsError::NotEmpty);
                    }
                }
                ReadCheck::RenameNoCycle {
                    src_inode,
                    dst_parent,
                } => {
                    if *src_inode == *dst_parent {
                        return Err(FsError::RenameCycle);
                    }
                    // Walk ancestors of dst_parent via reverse dentry check
                    if is_ancestor_in_tree(&branch.dentries, *src_inode, *dst_parent) {
                        return Err(FsError::RenameCycle);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn apply_plan(&mut self, plan: MutationPlan) -> FsResult<CommitOutcome> {
        if let Some(existing) = self.lookup_operation(plan.op_id, plan.payload_digest)? {
            return Ok(existing);
        }

        if let Err(e) = self.validate_plan(&plan) {
            match &e {
                FsError::StaleEpoch => return Err(FsError::StaleEpoch),
                FsError::Conflict(reason) => {
                    let out = CommitOutcome::Conflict {
                        reason: reason.clone(),
                    };
                    self.record_op_outcome(plan.op_id, plan.payload_digest, out.clone());
                    return Ok(out);
                }
                _ => {
                    return Err(e);
                }
            }
        }

        let b = self
            .branches
            .get_mut(&plan.branch_id)
            .ok_or(FsError::NotFound)?;
        let mut inodes = b.inodes.clone();
        let mut dentries = b.dentries.clone();

        for op in &plan.ops {
            match op {
                MetaOp::PutInode(meta) => {
                    inodes = inodes.insert(meta.id.0, meta.clone());
                }
                MetaOp::DeleteInode(ino) => {
                    inodes = inodes.remove(&ino.0);
                }
                MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                } => {
                    dentries = dentries.insert((parent.0, name.clone()), target.0);
                }
                MetaOp::DeleteDentry { parent, name } => {
                    dentries = dentries.remove(&(parent.0, name.clone()));
                }
                MetaOp::RegisterObject(rec) => {
                    self.objects.insert(rec.blob_id, rec.clone());
                }
                MetaOp::MarkBlobRetired(blob_id) => {
                    if let Some(obj) = self.objects.get_mut(blob_id) {
                        if obj.state == BlobState::Published || obj.state == BlobState::Staged {
                            obj.state = BlobState::Retired;
                        }
                    }
                }
            }
        }

        b.inodes = inodes;
        b.dentries = dentries;
        b.meta.active_rev += 1;
        let active_rev = b.meta.active_rev;
        if plan.durability == DurabilityMode::Durable {
            b.meta.durable_rev = active_rev;
            self.durable_rev = self.durable_rev.max(active_rev);
        }
        let outcome = CommitOutcome::Committed {
            active_rev,
            durable_rev: self.durable_rev,
        };
        self.record_op_outcome(plan.op_id, plan.payload_digest, outcome.clone());
        Ok(outcome)
    }

    pub fn mark_all_durable(&mut self) -> u64 {
        let mut max_rev = self.durable_rev;
        for b in self.branches.values_mut() {
            b.meta.durable_rev = b.meta.active_rev;
            max_rev = max_rev.max(b.meta.durable_rev);
        }
        self.durable_rev = max_rev;
        max_rev
    }

    pub fn readdir(
        &self,
        branch_id: BranchId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let branch = self.branches.get(&branch_id).ok_or(FsError::NotFound)?;
        Self::readdir_trees(&branch.inodes, &branch.dentries, parent, cookie, limit)
    }

    pub fn readdir_at_commit(
        &self,
        commit_id: CommitId,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let commit = self.commits.get(&commit_id).ok_or(FsError::NotFound)?;
        Self::readdir_trees(&commit.inodes, &commit.dentries, parent, cookie, limit)
    }

    fn readdir_trees(
        inodes: &PersistentBTree<u64, InodeMeta>,
        dentries: &PersistentBTree<(u64, String), u64>,
        parent: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let parent_meta = inodes.get(&parent.0).ok_or(FsError::NotFound)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }

        let start_name = cookie.map(|c| c.0.clone()).unwrap_or_default();
        let mut entries = Vec::new();
        let mut next_cookie = None;
        let max_items = if limit == 0 { usize::MAX } else { limit };

        dentries.range_from(&(parent.0, start_name.clone()), |(p, name), target| {
            if *p != parent.0 {
                return false;
            }
            if let Some(c) = cookie {
                if name <= &c.0 {
                    return true;
                }
            }
            if entries.len() < max_items {
                entries.push(Dentry {
                    name: name.clone(),
                    inode_id: InodeId(*target),
                });
                true
            } else {
                next_cookie = entries.last().map(|d: &Dentry| ReaddirCookie(d.name.clone()));
                false
            }
        });

        Ok(ReaddirPage {
            entries,
            next_cookie,
        })
    }

    pub fn publish_commit(
        &mut self,
        branch_id: BranchId,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        self.publish_commit_with_lineage(branch_id, None, None, message, summary, now_ns)
    }

    pub fn publish_commit_with_lineage(
        &mut self,
        branch_id: BranchId,
        custom_parents: Option<Vec<CommitId>>,
        custom_lineage: Option<LogicalLineageId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let commit_id = CommitId(self.alloc_id(1));
        let lineage_id = custom_lineage.unwrap_or_else(|| LogicalLineageId((self.pool_id.0 << 40) | self.alloc_id(1)));
        self.feed_seq += 1;
        let seq = self.feed_seq;

        let (node, epoch, inodes, dentries) = {
            let b = self
                .branches
                .get_mut(&branch_id)
                .ok_or(FsError::NotFound)?;
            let parents = custom_parents.unwrap_or_else(|| vec![b.meta.head_commit]);
            let node = CommitNode {
                id: commit_id,
                volume_id: b.meta.volume_id,
                branch_id,
                parents,
                lineage_id,
                active_rev: b.meta.active_rev,
                message,
                created_ns: now_ns,
            };
            b.meta.head_commit = commit_id;
            (node, b.meta.epoch, b.inodes.clone(), b.dentries.clone())
        };

        self.commits.insert(
            commit_id,
            CommitTreeSnapshot {
                node: node.clone(),
                inodes,
                dentries,
            },
        );

        let feed = self.feeds.entry(branch_id).or_default();
        if feed.entries.len() >= CHANGE_FEED_CAPACITY {
            if let Some(evicted) = feed.entries.pop_front() {
                feed.oldest_retained_seq = evicted.seq;
            }
        }
        feed.entries.push_back(ChangeFeedEntry {
            seq,
            branch_id,
            epoch,
            commit_id,
            summary,
            created_ns: now_ns,
        });

        Ok(node)
    }

    pub fn create_snapshot(
        &mut self,
        volume_id: VolumeId,
        branch_id: BranchId,
        name: String,
        durable: bool,
        now_ns: u64,
    ) -> FsResult<SnapshotMeta> {
        let commit = self.publish_commit(
            branch_id,
            Some(format!("snapshot:{name}")),
            ChangeSummary::default(),
            now_ns,
        )?;
        let snap_id = SnapshotId(self.alloc_id(1));
        let snap = SnapshotMeta {
            id: snap_id,
            volume_id,
            origin_branch: branch_id,
            commit_id: commit.id,
            name,
            durable,
            created_ns: now_ns,
        };
        self.snapshots.insert(snap_id, snap.clone());
        Ok(snap)
    }

    pub fn create_branch(
        &mut self,
        volume_id: VolumeId,
        name: String,
        base_commit: CommitId,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let commit_snap = self
            .commits
            .get(&base_commit)
            .ok_or(FsError::NotFound)?
            .clone();
        if commit_snap.node.volume_id != volume_id {
            return Err(FsError::InvalidArgument(
                "base_commit belongs to different volume".into(),
            ));
        }
        let branch_id = BranchId(self.alloc_id(1));
        let meta = BranchMeta {
            id: branch_id,
            volume_id,
            name,
            head_commit: base_commit,
            base_commit: Some(base_commit),
            epoch: BranchEpoch(1),
            active_rev: commit_snap.node.active_rev,
            durable_rev: 0,
            created_ns: now_ns,
        };
        self.branches.insert(
            branch_id,
            BranchTreeState {
                meta: meta.clone(),
                inodes: commit_snap.inodes,
                dentries: commit_snap.dentries,
            },
        );
        self.feeds.insert(branch_id, BranchFeedState::default());
        Ok(meta)
    }

    pub fn rollback_branch(
        &mut self,
        branch_id: BranchId,
        target_commit: CommitId,
    ) -> FsResult<BranchMeta> {
        let target = self
            .commits
            .get(&target_commit)
            .ok_or(FsError::NotFound)?
            .clone();
        let b = self
            .branches
            .get_mut(&branch_id)
            .ok_or(FsError::NotFound)?;
        if target.node.volume_id != b.meta.volume_id {
            return Err(FsError::InvalidArgument(
                "target commit belongs to different volume".into(),
            ));
        }

        b.inodes = target.inodes;
        b.dentries = target.dentries;
        b.meta.head_commit = target_commit;
        b.meta.epoch = BranchEpoch(b.meta.epoch.0 + 1);
        b.meta.active_rev += 1;

        self.feed_seq += 1;
        let barrier_seq = self.feed_seq;
        let feed = self.feeds.entry(branch_id).or_default();
        feed.entries.clear();
        feed.resync_before_seq = barrier_seq;
        feed.oldest_retained_seq = barrier_seq;

        Ok(b.meta.clone())
    }

    pub fn watch_commits(
        &self,
        branch_id: BranchId,
        from_seq: u64,
        limit: usize,
    ) -> FsResult<Vec<ChangeFeedEntry>> {
        if !self.branches.contains_key(&branch_id) {
            return Err(FsError::NotFound);
        }
        let Some(feed) = self.feeds.get(&branch_id) else {
            return Ok(Vec::new());
        };
        if feed.resync_before_seq > 0 && from_seq < feed.resync_before_seq {
            return Err(FsError::ResyncRequired);
        }
        if feed.oldest_retained_seq > 0 && from_seq < feed.oldest_retained_seq {
            return Err(FsError::ResyncRequired);
        }
        let max_items = if limit == 0 { usize::MAX } else { limit };
        let items = feed
            .entries
            .iter()
            .filter(|e| e.seq > from_seq)
            .take(max_items)
            .cloned()
            .collect();
        Ok(items)
    }

    pub fn collect_retention_roots(
        &self,
        pinned_inodes: &[InodeId],
        pinned_blobs: &[BlobId],
    ) -> RetentionRoots {
        let mut roots = RetentionRoots::default();
        for ino in pinned_inodes {
            roots.active_inodes.insert(*ino);
        }
        for b in pinned_blobs {
            roots.live_blobs.insert(*b);
        }

        let collect_tree = |inodes: &PersistentBTree<u64, InodeMeta>,
                            roots: &mut RetentionRoots| {
            inodes.iter_all(|_, meta| {
                roots.active_inodes.insert(meta.id);
                for ext in &meta.extents {
                    roots.live_blobs.insert(ext.blob_id);
                }
            });
        };

        for b in self.branches.values() {
            collect_tree(&b.inodes, &mut roots);
            roots.snapshot_commits.insert(b.meta.head_commit);
            if let Some(base) = b.meta.base_commit {
                roots.snapshot_commits.insert(base);
            }
        }
        for s in self.snapshots.values() {
            roots.snapshot_commits.insert(s.commit_id);
            if let Some(c) = self.commits.get(&s.commit_id) {
                collect_tree(&c.inodes, &mut roots);
            }
        }
        for a in self.sync_anchors.values() {
            roots.sync_anchor_commits.insert(a.commit_id);
            if let Some(c) = self.commits.get(&a.commit_id) {
                collect_tree(&c.inodes, &mut roots);
            }
        }
        for view in self.ephemeral_views.values() {
            collect_tree(&view.inodes, &mut roots);
        }
        for sess in self.merge_sessions.values() {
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

        roots
    }

    pub fn memory_stats(&self) -> MetadataMemoryStats {
        let inode_count: u64 = self.branches.values().map(|b| b.inodes.len() as u64).sum();
        let dentry_count: u64 = self.branches.values().map(|b| b.dentries.len() as u64).sum();
        let obj_count = self.objects.len() as u64;
        MetadataMemoryStats {
            estimated_bytes: inode_count * 264 + dentry_count * 96 + obj_count * 128,
            inode_count,
            branch_count: self.branches.len() as u64,
            wal_pending_bytes: 0,
        }
    }

    pub fn verify_integrity(&self) -> FsResult<Vec<String>> {
        let mut issues = Vec::new();
        for (bid, b) in &self.branches {
            let mut dentry_counts: HashMap<u64, u32> = HashMap::new();
            b.dentries.iter_all(|(parent, name), target| {
                if b.inodes.get(parent).is_none() {
                    issues.push(format!(
                        "branch {:?}: dentry ({}, {:?}) missing parent inode",
                        bid, parent, name
                    ));
                }
                if b.inodes.get(target).is_none() {
                    issues.push(format!(
                        "branch {:?}: dentry ({}, {:?}) -> {} missing target inode (INV-001)",
                        bid, parent, name, target
                    ));
                    return;
                }
                let cnt = dentry_counts.entry(*target).or_insert(0);
                *cnt = cnt.saturating_add(1);
            });
            b.inodes.iter_all(|_, meta| {
                let dentry_count = dentry_counts.get(&meta.id.0).copied().unwrap_or(0);
                if !meta.overlay_whiteout {
                    if meta.kind == NodeKind::Dir {
                        if meta.nlink != 1 {
                            issues.push(format!(
                                "branch {:?}: dir inode {} has nlink={} != 1 (INV-007)",
                                bid, meta.id, meta.nlink
                            ));
                        }
                        if meta.id == ROOT_INODE_ID {
                            if dentry_count != 0 {
                                issues.push(format!(
                                    "branch {:?}: root dir inode {} has {} parent dentries (INV-007)",
                                    bid, meta.id, dentry_count
                                ));
                            }
                        } else if dentry_count != 1 {
                            issues.push(format!(
                                "branch {:?}: dir inode {} has dentry_count={} != 1 (INV-007)",
                                bid, meta.id, dentry_count
                            ));
                        }
                    } else if meta.nlink == 0 && dentry_count == 0 {
                        // Active open-unlinked inode (`INV-008`) awaiting final handle close.
                    } else if meta.nlink != dentry_count {
                        issues.push(format!(
                            "branch {:?}: inode {} has nlink={} != dentry_count={} (INV-007)",
                            bid, meta.id, meta.nlink, dentry_count
                        ));
                    }
                }
                for ext in &meta.extents {
                    match self.objects.get(&ext.blob_id) {
                        None => issues.push(format!(
                            "branch {:?}: inode {} extent references missing blob {:?} (INV-003)",
                            bid, meta.id, ext.blob_id
                        )),
                        Some(obj)
                            if obj.state == BlobState::Deleted
                                || obj.state == BlobState::Reclaimable =>
                        {
                            issues.push(format!(
                                "branch {:?}: inode {} extent references {:?} in state {:?} (INV-009)",
                                bid, meta.id, ext.blob_id, obj.state
                            ));
                        }
                        _ => {}
                    }
                }
            });
        }
        Ok(issues)
    }

    pub fn list_volumes(&self) -> Vec<VolumeId> {
        let mut out: Vec<VolumeId> = self.volumes.keys().copied().collect();
        out.sort_by_key(|v| v.0);
        out
    }

    pub fn list_commits(&self, volume: VolumeId) -> Vec<CommitNode> {
        let mut out: Vec<CommitNode> = self
            .commits
            .values()
            .filter(|c| c.node.volume_id == volume)
            .map(|c| c.node.clone())
            .collect();
        out.sort_by_key(|c| c.id.0);
        out
    }

    pub fn list_sync_anchors(&self, volume: VolumeId) -> Vec<SyncAnchor> {
        let mut out: Vec<SyncAnchor> = self
            .sync_anchors
            .values()
            .filter(|a| a.volume_id == volume)
            .cloned()
            .collect();
        out.sort_by_key(|a| a.anchor_id);
        out
    }

    pub fn publish_merge_commit(
        &mut self,
        volume: VolumeId,
        branch: BranchId,
        parents: Vec<CommitId>,
        message: Option<String>,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<CommitNode> {
        let b_vol = self
            .branches
            .get(&branch)
            .ok_or(FsError::NotFound)?
            .meta
            .volume_id;
        if b_vol != volume {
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
            let p_node = self.commits.get(&parent).ok_or(FsError::NotFound)?;
            if p_node.node.volume_id != volume {
                return Err(FsError::InvalidArgument(
                    "parent commit belongs to different volume".into(),
                ));
            }
        }
        self.publish_commit_with_lineage(branch, Some(parents), None, message, summary, now_ns)
    }

    pub fn put_merge_session(&mut self, session: StagedMergeSession) {
        self.merge_sessions.insert(session.session_id, session);
    }

    pub fn get_merge_session(&self, session_id: MergeSessionId) -> Option<StagedMergeSession> {
        self.merge_sessions.get(&session_id).cloned()
    }

    pub fn list_merge_sessions(&self, branch: Option<BranchId>) -> Vec<StagedMergeSession> {
        let mut out: Vec<StagedMergeSession> = self
            .merge_sessions
            .values()
            .filter(|s| branch.map_or(true, |b| s.target_branch == b))
            .cloned()
            .collect();
        out.sort_by_key(|s| s.session_id.0);
        out
    }

    pub fn delete_merge_session(&mut self, session_id: MergeSessionId) -> bool {
        self.merge_sessions.remove(&session_id).is_some()
    }

    pub fn export_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        let snap = self.commits.get(&commit).ok_or(FsError::NotFound)?;
        let mut inodes = Vec::new();
        snap.inodes.iter_all(|_, v| inodes.push(v.clone()));
        let mut dentries = Vec::new();
        snap.dentries.iter_all(|(parent, name), target| {
            dentries.push(ExportedDentryRecord {
                parent: InodeId(*parent),
                name: name.clone(),
                target: InodeId(*target),
            });
        });
        Ok(CommitTreeExport {
            node: snap.node.clone(),
            inodes,
            dentries,
        })
    }

    pub fn import_commit_snapshot(&mut self, export: CommitTreeExport) -> FsResult<()> {
        self.next_id = self.next_id.max(export.node.id.0.saturating_add(1));
        if self.commits.contains_key(&export.node.id) {
            return Ok(());
        }
        let mut inodes = PersistentBTree::new();
        for meta in export.inodes {
            inodes = inodes.insert(meta.id.0, meta);
        }
        let mut dentries = PersistentBTree::new();
        for d in export.dentries {
            dentries = dentries.insert((d.parent.0, d.name), d.target.0);
        }
        self.commits.insert(
            export.node.id,
            CommitTreeSnapshot {
                node: export.node,
                inodes,
                dentries,
            },
        );
        Ok(())
    }

    pub fn advance_branch_head_checked(
        &mut self,
        branch: BranchId,
        expected_head: CommitId,
        expected_epoch: BranchEpoch,
        new_head: CommitId,
        summary: ChangeSummary,
        now_ns: u64,
    ) -> FsResult<BranchMeta> {
        let target = self
            .commits
            .get(&new_head)
            .ok_or(FsError::NotFound)?
            .clone();
        let b = self.branches.get_mut(&branch).ok_or(FsError::NotFound)?;
        if target.node.volume_id != b.meta.volume_id {
            return Err(FsError::InvalidArgument(
                "new_head commit belongs to different volume".into(),
            ));
        }
        if b.meta.epoch != expected_epoch {
            return Err(FsError::StaleEpoch);
        }
        if b.meta.head_commit != expected_head {
            return Err(FsError::SyncDiverged(format!(
                "branch {:?} head {:?} != expected {:?}",
                branch, b.meta.head_commit, expected_head
            )));
        }

        b.inodes = target.inodes;
        b.dentries = target.dentries;
        b.meta.head_commit = new_head;
        b.meta.active_rev += 1;
        let epoch = b.meta.epoch;
        let updated_meta = b.meta.clone();

        self.feed_seq += 1;
        let seq = self.feed_seq;
        let feed = self.feeds.entry(branch).or_default();
        if feed.entries.len() >= CHANGE_FEED_CAPACITY {
            if let Some(ev) = feed.entries.pop_front() {
                feed.oldest_retained_seq = ev.seq;
            }
        }
        feed.entries.push_back(ChangeFeedEntry {
            seq,
            branch_id: branch,
            epoch,
            commit_id: new_head,
            summary,
            created_ns: now_ns,
        });

        Ok(updated_meta)
    }

    pub fn record_lease(&mut self, mut rec: LeaseRecord) {
        if rec.fencing_token.0 > self.max_fencing_token {
            self.max_fencing_token = rec.fencing_token.0;
        }
        if let Some(existing) = self.leases.get(&rec.branch_id) {
            if existing.fencing_token > rec.fencing_token {
                rec = existing.clone();
            }
        }
        self.leases.insert(rec.branch_id, rec);
    }

    pub fn revoke_lease(
        &mut self,
        branch_id: BranchId,
        lease_id: LeaseId,
        fencing_token: FencingToken,
    ) {
        if fencing_token.0 > self.max_fencing_token {
            self.max_fencing_token = fencing_token.0;
        }
        if let Some(existing) = self.leases.get_mut(&branch_id) {
            if existing.lease_id == lease_id || existing.fencing_token <= fencing_token {
                existing.revoked = true;
            }
        }
    }

    pub fn set_shard_map(&mut self, map: ShardMapSnapshot) {
        let should_update = self
            .shard_map
            .as_ref()
            .map(|cur| map.epoch >= cur.epoch)
            .unwrap_or(true);
        if should_update {
            self.shard_map = Some(map);
        }
    }

    /// Computes a deterministic BLAKE3 digest across canonical sorted state for cross-replica equality checks.
    pub fn canonical_digest(&self) -> [u8; 32] {
        let volumes: BTreeMap<_, _> = self.volumes.iter().map(|(&k, &v)| (k, v)).collect();
        let branches: Vec<_> = {
            let mut keys: Vec<_> = self.branches.keys().copied().collect();
            keys.sort();
            keys.into_iter()
                .map(|bid| {
                    let b = &self.branches[&bid];
                    let mut inodes = Vec::new();
                    b.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                    let mut dentries = Vec::new();
                    b.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                    (&b.meta, inodes, dentries)
                })
                .collect()
        };
        let commits: Vec<_> = {
            let mut keys: Vec<_> = self.commits.keys().copied().collect();
            keys.sort();
            keys.into_iter()
                .map(|cid| {
                    let c = &self.commits[&cid];
                    let mut inodes = Vec::new();
                    c.inodes.iter_all(|k, v| inodes.push((*k, v.clone())));
                    let mut dentries = Vec::new();
                    c.dentries.iter_all(|k, v| dentries.push((k.clone(), *v)));
                    (&c.node, inodes, dentries)
                })
                .collect()
        };
        let snapshots: BTreeMap<_, _> = self.snapshots.iter().map(|(&k, v)| (k, v)).collect();
        let sync_anchors: BTreeMap<_, _> = self.sync_anchors.iter().map(|(&k, v)| (k, v)).collect();
        let objects: BTreeMap<_, _> = self.objects.iter().map(|(&k, v)| (k, v)).collect();
        let op_cache: BTreeMap<_, _> = self.op_cache.iter().map(|(&k, v)| (k, v)).collect();
        let merge_sessions: BTreeMap<_, _> =
            self.merge_sessions.iter().map(|(&k, v)| (k, v)).collect();
        let bytes = serde_json::to_vec(&(
            self.pool_id,
            self.next_id,
            self.durable_rev,
            self.feed_seq,
            volumes,
            branches,
            commits,
            snapshots,
            sync_anchors,
            objects,
            op_cache,
            merge_sessions,
            &self.leases,
            self.max_fencing_token,
            &self.shard_map,
        ))
        .unwrap_or_default();
        *blake3::hash(&bytes).as_bytes()
    }
}

fn is_ancestor_in_tree(
    dentries: &PersistentBTree<(u64, String), u64>,
    candidate_ancestor: InodeId,
    node: InodeId,
) -> bool {
    let mut parent_map: BTreeMap<u64, u64> = BTreeMap::new();
    dentries.iter_all(|(p, _), t| {
        parent_map.insert(*t, *p);
    });
    let mut cur = node.0;
    let mut visited = BTreeSet::new();
    while cur != ROOT_INODE_ID.0 && visited.insert(cur) {
        if cur == candidate_ancestor.0 {
            return true;
        }
        match parent_map.get(&cur) {
            Some(&p) => cur = p,
            None => break,
        }
    }
    cur == candidate_ancestor.0
}
