use parking_lot::Mutex;
use proto_common::{
    BranchEpoch, BranchId, Dentry, DurabilityMode, FsError, FsResult, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, ReaddirCookie, ReaddirPage, SnapshotId, TxOutcome,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::common::{check_is_ancestor_via_scan, make_root_inode, paginate_dentries, validate_plan_against_view};
use crate::kv_backend::TransactionalKv;

const MAX_KEYS: usize = 31; // B-tree node capacity before split (order 32)

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CowNode<K, V> {
    Leaf {
        entries: Vec<(K, V)>,
    },
    Internal {
        keys: Vec<K>,
        children: Vec<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CowRoot {
    inode_root: u64,
    dentry_root: u64,
    rev: u64,
    epoch: BranchEpoch,
}

/// Route B: Persistent Node-Addressed CoW B-Tree stored in TransactionalKv (`Memory` or `redb`).
/// Measures genuine double-CoW write amplification when backed by `redb`, with zero branch-depth read amplification.
pub struct CowTreeEngine {
    kv: Arc<dyn TransactionalKv>,
    next_node_id: AtomicU64,
    write_lock: Mutex<()>,
    name: &'static str,
}

impl CowTreeEngine {
    pub fn new(name: &'static str, kv: Arc<dyn TransactionalKv>) -> FsResult<Self> {
        let engine = Self {
            kv,
            next_node_id: AtomicU64::new(10),
            write_lock: Mutex::new(()),
            name,
        };
        engine.ensure_initialized()?;
        Ok(engine)
    }

    fn alloc_node_id(&self) -> u64 {
        self.next_node_id.fetch_add(1, Ordering::Relaxed)
    }

    fn ensure_initialized(&self) -> FsResult<()> {
        if self.kv.get(&branch_root_key(BranchId(0)))?.is_some() {
            return Ok(());
        }
        let inode_node: CowNode<u64, InodeMeta> = CowNode::Leaf {
            entries: vec![(1, make_root_inode())],
        };
        let dentry_node: CowNode<(u64, String), u64> = CowNode::Leaf {
            entries: Vec::new(),
        };
        let ino_id = self.alloc_node_id();
        let den_id = self.alloc_node_id();
        let root = CowRoot {
            inode_root: ino_id,
            dentry_root: den_id,
            rev: 1,
            epoch: BranchEpoch(1),
        };
        let puts = vec![
            (node_key(ino_id), to_json(&inode_node)?),
            (node_key(den_id), to_json(&dentry_node)?),
            (branch_root_key(BranchId(0)), to_json(&root)?),
        ];
        self.kv.apply_batch(puts, vec![])
    }

    fn load_branch_root(&self, branch: BranchId) -> FsResult<CowRoot> {
        let raw = self
            .kv
            .get(&branch_root_key(branch))?
            .ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    fn load_snapshot_root(&self, snap: SnapshotId) -> FsResult<CowRoot> {
        let raw = self
            .kv
            .get(&snapshot_root_key(snap))?
            .ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    fn load_node<K, V>(&self, node_id: u64) -> FsResult<CowNode<K, V>>
    where
        K: for<'de> Deserialize<'de>,
        V: for<'de> Deserialize<'de>,
    {
        let raw = self
            .kv
            .get(&node_key(node_id))?
            .ok_or_else(|| FsError::CorruptionDetected(format!("missing cow node {node_id}")))?;
        from_json(&raw)
    }

    fn tree_get<K, V>(&self, root_id: u64, key: &K) -> FsResult<Option<V>>
    where
        K: Ord + Clone + for<'de> Deserialize<'de>,
        V: Clone + for<'de> Deserialize<'de>,
    {
        let mut cur = root_id;
        loop {
            match self.load_node::<K, V>(cur)? {
                CowNode::Leaf { entries } => {
                    return Ok(entries
                        .binary_search_by(|(k, _)| k.cmp(key))
                        .ok()
                        .map(|idx| entries[idx].1.clone()));
                }
                CowNode::Internal { keys, children } => {
                    let idx = match keys.binary_search(key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    cur = children[idx];
                }
            }
        }
    }

    fn tree_range_collect<K, V>(&self, root_id: u64, start: &K, mut on_kv: impl FnMut(&K, &V) -> bool) -> FsResult<()>
    where
        K: Ord + Clone + for<'de> Deserialize<'de>,
        V: Clone + for<'de> Deserialize<'de>,
    {
        self.tree_range_rec(root_id, start, &mut on_kv)?;
        Ok(())
    }

    fn tree_range_rec<K, V>(
        &self,
        node_id: u64,
        start: &K,
        on_kv: &mut impl FnMut(&K, &V) -> bool,
    ) -> FsResult<bool>
    where
        K: Ord + Clone + for<'de> Deserialize<'de>,
        V: Clone + for<'de> Deserialize<'de>,
    {
        match self.load_node::<K, V>(node_id)? {
            CowNode::Leaf { entries } => {
                let start_idx = entries.partition_point(|(k, _)| k < start);
                for (k, v) in &entries[start_idx..] {
                    if !on_kv(k, v) {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            CowNode::Internal { keys, children } => {
                let start_child = keys.partition_point(|k| k <= start);
                for &cid in &children[start_child..] {
                    if !self.tree_range_rec(cid, start, on_kv)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    fn tree_insert<K, V>(
        &self,
        root_id: u64,
        key: K,
        val: V,
        staged_nodes: &mut Vec<(Vec<u8>, Vec<u8>)>,
        local_cache: &mut BTreeMap<u64, CowNode<K, V>>,
    ) -> FsResult<u64>
    where
        K: Ord + Clone + Serialize + for<'de> Deserialize<'de>,
        V: Clone + Serialize + for<'de> Deserialize<'de>,
    {
        enum InsertRes<K> {
            Single(u64),
            Split(u64, K, u64),
        }

        fn load<K, V>(
            engine: &CowTreeEngine,
            id: u64,
            cache: &BTreeMap<u64, CowNode<K, V>>,
        ) -> FsResult<CowNode<K, V>>
        where
            K: Clone + for<'de> Deserialize<'de>,
            V: Clone + for<'de> Deserialize<'de>,
        {
            if let Some(n) = cache.get(&id) {
                return Ok(n.clone());
            }
            engine.load_node(id)
        }

        fn emit<K, V>(
            engine: &CowTreeEngine,
            node: CowNode<K, V>,
            staged: &mut Vec<(Vec<u8>, Vec<u8>)>,
            cache: &mut BTreeMap<u64, CowNode<K, V>>,
        ) -> FsResult<u64>
        where
            K: Clone + Serialize,
            V: Clone + Serialize,
        {
            let id = engine.alloc_node_id();
            staged.push((node_key(id), to_json(&node)?));
            cache.insert(id, node);
            Ok(id)
        }

        fn rec<K, V>(
            engine: &CowTreeEngine,
            node_id: u64,
            key: K,
            val: V,
            staged: &mut Vec<(Vec<u8>, Vec<u8>)>,
            cache: &mut BTreeMap<u64, CowNode<K, V>>,
        ) -> FsResult<InsertRes<K>>
        where
            K: Ord + Clone + Serialize + for<'de> Deserialize<'de>,
            V: Clone + Serialize + for<'de> Deserialize<'de>,
        {
            match load(engine, node_id, cache)? {
                CowNode::Leaf { mut entries } => {
                    match entries.binary_search_by(|(k, _)| k.cmp(&key)) {
                        Ok(idx) => entries[idx].1 = val,
                        Err(idx) => entries.insert(idx, (key, val)),
                    }
                    if entries.len() <= MAX_KEYS {
                        let nid = emit(engine, CowNode::Leaf { entries }, staged, cache)?;
                        Ok(InsertRes::Single(nid))
                    } else {
                        let mid = entries.len() / 2;
                        let right = entries.split_off(mid);
                        let sep = right[0].0.clone();
                        let l_id = emit(engine, CowNode::Leaf { entries }, staged, cache)?;
                        let r_id = emit(engine, CowNode::Leaf { entries: right }, staged, cache)?;
                        Ok(InsertRes::Split(l_id, sep, r_id))
                    }
                }
                CowNode::Internal {
                    mut keys,
                    mut children,
                } => {
                    let idx = match keys.binary_search(&key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    match rec(engine, children[idx], key, val, staged, cache)? {
                        InsertRes::Single(new_child) => {
                            children[idx] = new_child;
                            let nid = emit(engine, CowNode::Internal { keys, children }, staged, cache)?;
                            Ok(InsertRes::Single(nid))
                        }
                        InsertRes::Split(l, sep, r) => {
                            children[idx] = l;
                            keys.insert(idx, sep);
                            children.insert(idx + 1, r);
                            if keys.len() <= MAX_KEYS {
                                let nid = emit(engine, CowNode::Internal { keys, children }, staged, cache)?;
                                Ok(InsertRes::Single(nid))
                            } else {
                                let mid = keys.len() / 2;
                                let up_sep = keys[mid].clone();
                                let right_keys = keys.split_off(mid + 1);
                                keys.pop(); // remove up_sep
                                let right_children = children.split_off(mid + 1);
                                let l_id = emit(engine, CowNode::Internal { keys, children }, staged, cache)?;
                                let r_id = emit(
                                    engine,
                                    CowNode::Internal {
                                        keys: right_keys,
                                        children: right_children,
                                    },
                                    staged,
                                    cache,
                                )?;
                                Ok(InsertRes::Split(l_id, up_sep, r_id))
                            }
                        }
                    }
                }
            }
        }

        match rec(self, root_id, key, val, staged_nodes, local_cache)? {
            InsertRes::Single(nid) => Ok(nid),
            InsertRes::Split(l, sep, r) => {
                let root_node = CowNode::Internal {
                    keys: vec![sep],
                    children: vec![l, r],
                };
                let rid = self.alloc_node_id();
                staged_nodes.push((node_key(rid), to_json(&root_node)?));
                local_cache.insert(rid, root_node);
                Ok(rid)
            }
        }
    }

    fn tree_remove<K, V>(
        &self,
        root_id: u64,
        key: &K,
        staged_nodes: &mut Vec<(Vec<u8>, Vec<u8>)>,
        local_cache: &mut BTreeMap<u64, CowNode<K, V>>,
    ) -> FsResult<u64>
    where
        K: Ord + Clone + Serialize + for<'de> Deserialize<'de>,
        V: Clone + Serialize + for<'de> Deserialize<'de>,
    {
        fn load<K, V>(
            engine: &CowTreeEngine,
            id: u64,
            cache: &BTreeMap<u64, CowNode<K, V>>,
        ) -> FsResult<CowNode<K, V>>
        where
            K: Clone + for<'de> Deserialize<'de>,
            V: Clone + for<'de> Deserialize<'de>,
        {
            if let Some(n) = cache.get(&id) {
                return Ok(n.clone());
            }
            engine.load_node(id)
        }

        fn rec<K, V>(
            engine: &CowTreeEngine,
            node_id: u64,
            key: &K,
            staged: &mut Vec<(Vec<u8>, Vec<u8>)>,
            cache: &mut BTreeMap<u64, CowNode<K, V>>,
        ) -> FsResult<Option<u64>>
        where
            K: Ord + Clone + Serialize + for<'de> Deserialize<'de>,
            V: Clone + Serialize + for<'de> Deserialize<'de>,
        {
            match load(engine, node_id, cache)? {
                CowNode::Leaf { mut entries } => {
                    if let Ok(idx) = entries.binary_search_by(|(k, _)| k.cmp(key)) {
                        entries.remove(idx);
                        let id = engine.alloc_node_id();
                        let node = CowNode::Leaf { entries };
                        staged.push((node_key(id), to_json(&node)?));
                        cache.insert(id, node);
                        Ok(Some(id))
                    } else {
                        Ok(None)
                    }
                }
                CowNode::Internal { keys, mut children } => {
                    let idx = match keys.binary_search(key) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    };
                    if let Some(new_child) = rec(engine, children[idx], key, staged, cache)? {
                        children[idx] = new_child;
                        let id = engine.alloc_node_id();
                        let node = CowNode::Internal { keys, children };
                        staged.push((node_key(id), to_json(&node)?));
                        cache.insert(id, node);
                        Ok(Some(id))
                    } else {
                        Ok(None)
                    }
                }
            }
        }

        Ok(rec(self, root_id, key, staged_nodes, local_cache)?.unwrap_or(root_id))
    }

    fn dentry_lookup_root(&self, root_id: u64, parent: InodeId, name: &str) -> FsResult<Option<InodeId>> {
        let key = (parent.0, name.to_string());
        Ok(self.tree_get::<(u64, String), u64>(root_id, &key)?.map(InodeId))
    }

    fn dentry_readdir_root(
        &self,
        root_id: u64,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let start = (dir.0, String::new());
        let mut map = BTreeMap::new();
        self.tree_range_collect::<(u64, String), u64>(root_id, &start, |(p, name), &ino| {
            if *p != dir.0 {
                return false;
            }
            map.insert(name.clone(), Some(InodeId(ino)));
            true
        })?;
        Ok(paginate_dentries(map, cookie, limit))
    }

    fn find_parent_root(&self, root_id: u64, target: InodeId) -> FsResult<Option<InodeId>> {
        let mut found = None;
        self.tree_range_collect::<(u64, String), u64>(root_id, &(0, String::new()), |(p, _), &ino| {
            if ino == target.0 {
                found = Some(InodeId(*p));
                return false;
            }
            true
        })?;
        Ok(found)
    }
}

impl MetadataEngine for CowTreeEngine {
    fn engine_name(&self) -> &'static str {
        self.name
    }

    fn durability_mode(&self) -> DurabilityMode {
        self.kv.durability_mode()
    }

    fn current_revision(&self, branch: BranchId) -> FsResult<u64> {
        Ok(self.load_branch_root(branch)?.rev)
    }

    fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        Ok(self.load_branch_root(branch)?.epoch)
    }

    fn get_inode(&self, branch: BranchId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let r = self.load_branch_root(branch)?;
        self.tree_get::<u64, InodeMeta>(r.inode_root, &id.0)
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let r = self.load_branch_root(branch)?;
        self.dentry_lookup_root(r.dentry_root, parent, name)
    }

    fn readdir(
        &self,
        branch: BranchId,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let r = self.load_branch_root(branch)?;
        self.dentry_readdir_root(r.dentry_root, dir, cookie, limit)
    }

    fn is_dir_empty(&self, branch: BranchId, dir: InodeId) -> FsResult<bool> {
        let r = self.load_branch_root(branch)?;
        let start = (dir.0, String::new());
        let mut empty = true;
        self.tree_range_collect::<(u64, String), u64>(r.dentry_root, &start, |(p, _), _| {
            if *p == dir.0 {
                empty = false;
                return false;
            }
            false
        })?;
        Ok(empty)
    }

    fn is_ancestor(
        &self,
        branch: BranchId,
        ancestor: InodeId,
        descendant: InodeId,
    ) -> FsResult<bool> {
        let r = self.load_branch_root(branch)?;
        check_is_ancestor_via_scan(ancestor, descendant, |id| {
            self.find_parent_root(r.dentry_root, id)
        })
    }

    fn apply_plan(&self, plan: &MutationPlan) -> TxOutcome {
        let _g = self.write_lock.lock();
        if let Err(e) = validate_plan_against_view(self, plan) {
            return match e {
                FsError::Conflict(msg) => TxOutcome::Conflict(msg),
                other => TxOutcome::Aborted(other),
            };
        }
        let mut root = match self.load_branch_root(plan.branch_id) {
            Ok(r) => r,
            Err(e) => return TxOutcome::Aborted(e),
        };
        let mut staged = Vec::new();
        let mut ino_cache: BTreeMap<u64, CowNode<u64, InodeMeta>> = BTreeMap::new();
        let mut den_cache: BTreeMap<u64, CowNode<(u64, String), u64>> = BTreeMap::new();

        for op in &plan.ops {
            match op {
                MetaOp::CreateInode { inode } | MetaOp::UpdateInode { inode } => {
                    match self.tree_insert(
                        root.inode_root,
                        inode.id.0,
                        inode.clone(),
                        &mut staged,
                        &mut ino_cache,
                    ) {
                        Ok(nr) => root.inode_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::DeleteInode { id } => {
                    match self.tree_remove(root.inode_root, &id.0, &mut staged, &mut ino_cache) {
                        Ok(nr) => root.inode_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                } => {
                    match self.tree_insert(
                        root.dentry_root,
                        (parent.0, name.clone()),
                        target.0,
                        &mut staged,
                        &mut den_cache,
                    ) {
                        Ok(nr) => root.dentry_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::RemoveDentry { parent, name } => {
                    match self.tree_remove(
                        root.dentry_root,
                        &(parent.0, name.clone()),
                        &mut staged,
                        &mut den_cache,
                    ) {
                        Ok(nr) => root.dentry_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::Rename {
                    src_parent,
                    src_name,
                    dst_parent,
                    dst_name,
                    overwrite,
                } => {
                    // Check local staged cache first if prior op in same plan modified dentry_root.
                    let src_key = (src_parent.0, src_name.clone());
                    let src_target = if let Some(v) = tree_get_with_cache(self, root.dentry_root, &src_key, &den_cache) {
                        match v {
                            Ok(Some(id)) => id,
                            Ok(None) => return TxOutcome::Aborted(FsError::NotFound),
                            Err(e) => return TxOutcome::Aborted(e),
                        }
                    } else {
                        return TxOutcome::Aborted(FsError::NotFound);
                    };
                    let dst_key = (dst_parent.0, dst_name.clone());
                    if let Some(Ok(Some(_))) = tree_get_with_cache(self, root.dentry_root, &dst_key, &den_cache) {
                        if !*overwrite {
                            return TxOutcome::Aborted(FsError::AlreadyExists);
                        }
                    }
                    match self.tree_remove(root.dentry_root, &src_key, &mut staged, &mut den_cache) {
                        Ok(nr) => root.dentry_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                    match self.tree_insert(
                        root.dentry_root,
                        dst_key,
                        src_target,
                        &mut staged,
                        &mut den_cache,
                    ) {
                        Ok(nr) => root.dentry_root = nr,
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
            }
        }
        root.rev += 1;
        match to_json(&root) {
            Ok(v) => staged.push((branch_root_key(plan.branch_id), v)),
            Err(e) => return TxOutcome::Aborted(e),
        }
        match self.kv.apply_batch(staged, vec![]) {
            Ok(()) => TxOutcome::Committed { revision: root.rev },
            Err(e) => TxOutcome::Aborted(e),
        }
    }

    fn create_snapshot(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let r = self.load_branch_root(branch)?;
        self.kv
            .apply_batch(vec![(snapshot_root_key(snapshot), to_json(&r)?)], vec![])?;
        Ok(r.rev)
    }

    fn create_branch_from_snapshot(
        &self,
        snapshot: SnapshotId,
        new_branch: BranchId,
    ) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let sr = self.load_snapshot_root(snapshot)?;
        if self.kv.get(&branch_root_key(new_branch))?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        let br = CowRoot {
            inode_root: sr.inode_root,
            dentry_root: sr.dentry_root,
            rev: 0,
            epoch: BranchEpoch(1),
        };
        self.kv
            .apply_batch(vec![(branch_root_key(new_branch), to_json(&br)?)], vec![])
    }

    fn rollback_branch(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<BranchEpoch> {
        let _g = self.write_lock.lock();
        let mut cur = self.load_branch_root(branch)?;
        let sr = self.load_snapshot_root(snapshot)?;
        cur.inode_root = sr.inode_root;
        cur.dentry_root = sr.dentry_root;
        cur.epoch = BranchEpoch(cur.epoch.0 + 1);
        cur.rev += 1;
        self.kv
            .apply_batch(vec![(branch_root_key(branch), to_json(&cur)?)], vec![])?;
        Ok(cur.epoch)
    }

    fn get_snapshot_inode(&self, snapshot: SnapshotId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let r = self.load_snapshot_root(snapshot)?;
        self.tree_get::<u64, InodeMeta>(r.inode_root, &id.0)
    }

    fn lookup_snapshot_dentry(
        &self,
        snapshot: SnapshotId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let r = self.load_snapshot_root(snapshot)?;
        self.dentry_lookup_root(r.dentry_root, parent, name)
    }

    fn readdir_snapshot(&self, snapshot: SnapshotId, dir: InodeId) -> FsResult<Vec<Dentry>> {
        let r = self.load_snapshot_root(snapshot)?;
        let page = self.dentry_readdir_root(r.dentry_root, dir, None, usize::MAX)?;
        Ok(page.entries)
    }

    fn sync_durable(&self) -> FsResult<()> {
        self.kv.sync_durable()
    }

    fn bytes_written(&self) -> u64 {
        self.kv.bytes_written()
    }

    fn approx_memory_bytes(&self) -> usize {
        self.kv.approx_memory_bytes()
    }
}

fn tree_get_with_cache<K, V>(
    engine: &CowTreeEngine,
    root_id: u64,
    key: &K,
    cache: &BTreeMap<u64, CowNode<K, V>>,
) -> Option<FsResult<Option<V>>>
where
    K: Ord + Clone + for<'de> Deserialize<'de>,
    V: Clone + for<'de> Deserialize<'de>,
{
    let mut cur = root_id;
    loop {
        let node = match cache.get(&cur) {
            Some(n) => Ok(n.clone()),
            None => engine.load_node::<K, V>(cur),
        };
        match node {
            Err(e) => return Some(Err(e)),
            Ok(CowNode::Leaf { entries }) => {
                return Some(Ok(entries
                    .binary_search_by(|(k, _)| k.cmp(key))
                    .ok()
                    .map(|idx| entries[idx].1.clone())));
            }
            Ok(CowNode::Internal { keys, children }) => {
                let idx = match keys.binary_search(key) {
                    Ok(i) => i + 1,
                    Err(i) => i,
                };
                cur = children[idx];
            }
        }
    }
}

fn to_json<T: Serialize>(v: &T) -> FsResult<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| FsError::Io(e.to_string()))
}

fn from_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> FsResult<T> {
    serde_json::from_slice(bytes).map_err(|e| FsError::Io(e.to_string()))
}

fn branch_root_key(b: BranchId) -> Vec<u8> {
    let mut k = b"cb/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn snapshot_root_key(s: SnapshotId) -> Vec<u8> {
    let mut k = b"cs/".to_vec();
    k.extend_from_slice(&s.0.to_be_bytes());
    k
}

fn node_key(id: u64) -> Vec<u8> {
    let mut k = b"cn/".to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}
