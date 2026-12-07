use parking_lot::Mutex;
use proto_common::{
    BranchEpoch, BranchId, Dentry, DurabilityMode, FsError, FsResult, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, ReaddirCookie, ReaddirPage, SnapshotId, TxOutcome,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::common::{
    check_is_ancestor_via_scan, make_root_inode, paginate_dentries, validate_plan_against_view,
};
use crate::kv_backend::TransactionalKv;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MvccBranch {
    head_rev: u64,
    epoch: BranchEpoch,
    base_snapshot: Option<SnapshotId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MvccSnapshot {
    branch: BranchId,
    rev: u64,
    base_snapshot: Option<SnapshotId>,
}

/// Route A: Logical MVCC with branch-local revisions, base snapshot chain, and tombstones.
pub struct LogicalMvccEngine {
    kv: Arc<dyn TransactionalKv>,
    write_lock: Mutex<()>,
    name: &'static str,
}

impl LogicalMvccEngine {
    pub fn new(name: &'static str, kv: Arc<dyn TransactionalKv>) -> FsResult<Self> {
        let engine = Self {
            kv,
            write_lock: Mutex::new(()),
            name,
        };
        engine.ensure_initialized()?;
        Ok(engine)
    }

    fn ensure_initialized(&self) -> FsResult<()> {
        if self.kv.get(&branch_key(BranchId(0)))?.is_some() {
            return Ok(());
        }
        let b = MvccBranch {
            head_rev: 1,
            epoch: BranchEpoch(1),
            base_snapshot: None,
        };
        let root = make_root_inode();
        let puts = vec![
            (branch_key(BranchId(0)), bincode_json(&b)?),
            (inode_key(BranchId(0), InodeId(1), 1), bincode_json(&Some(root))?),
        ];
        self.kv.apply_batch(puts, vec![])
    }

    fn load_branch(&self, branch: BranchId) -> FsResult<MvccBranch> {
        let raw = self
            .kv
            .get(&branch_key(branch))?
            .ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    fn load_snapshot(&self, snap: SnapshotId) -> FsResult<MvccSnapshot> {
        let raw = self
            .kv
            .get(&snapshot_key(snap))?
            .ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    /// Resolves the inheritance chain [(branch_id, max_rev)] from leaf branch to root base.
    fn resolve_chain(&self, branch: BranchId, max_rev: Option<u64>) -> FsResult<Vec<(BranchId, u64)>> {
        let mut chain = Vec::new();
        let b = self.load_branch(branch)?;
        let rev = max_rev.unwrap_or(b.head_rev);
        chain.push((branch, rev));
        let mut next_snap = b.base_snapshot;
        while let Some(sid) = next_snap {
            let snap = self.load_snapshot(sid)?;
            chain.push((snap.branch, snap.rev));
            next_snap = snap.base_snapshot;
        }
        Ok(chain)
    }

    fn get_inode_at_chain(
        &self,
        chain: &[(BranchId, u64)],
        id: InodeId,
    ) -> FsResult<Option<InodeMeta>> {
        for &(bid, max_rev) in chain {
            let prefix = inode_prefix(bid, id);
            let rows = self.kv.scan_prefix(&prefix)?;
            // Keys are big-endian rev ascending; pick latest <= max_rev.
            let mut latest: Option<(u64, Option<InodeMeta>)> = None;
            for (k, v) in rows {
                if k.len() < prefix.len() + 8 {
                    continue;
                }
                let rev = u64::from_be_bytes(k[prefix.len()..prefix.len() + 8].try_into().unwrap());
                if rev <= max_rev {
                    let parsed: Option<InodeMeta> = from_json(&v)?;
                    latest = Some((rev, parsed));
                }
            }
            if let Some((_, val)) = latest {
                return Ok(val);
            }
        }
        Ok(None)
    }

    fn lookup_dentry_at_chain(
        &self,
        chain: &[(BranchId, u64)],
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        for &(bid, max_rev) in chain {
            let prefix = dentry_exact_prefix(bid, parent, name);
            let rows = self.kv.scan_prefix(&prefix)?;
            let mut latest: Option<(u64, Option<InodeId>)> = None;
            for (k, v) in rows {
                if k.len() != prefix.len() + 8 {
                    continue;
                }
                let rev = u64::from_be_bytes(k[prefix.len()..].try_into().unwrap());
                if rev <= max_rev {
                    let parsed: Option<InodeId> = from_json(&v)?;
                    latest = Some((rev, parsed));
                }
            }
            if let Some((_, val)) = latest {
                return Ok(val);
            }
        }
        Ok(None)
    }

    fn collect_dir_entries_at_chain(
        &self,
        chain: &[(BranchId, u64)],
        dir: InodeId,
    ) -> FsResult<BTreeMap<String, Option<InodeId>>> {
        // Walk from oldest ancestor to newest leaf so newer entries/tombstones override older ones.
        let mut merged: BTreeMap<String, Option<InodeId>> = BTreeMap::new();
        for &(bid, max_rev) in chain.iter().rev() {
            let prefix = dentry_dir_prefix(bid, dir);
            let rows = self.kv.scan_prefix(&prefix)?;
            // Track latest rev <= max_rev per name within this branch layer.
            let mut layer_latest: BTreeMap<String, (u64, Option<InodeId>)> = BTreeMap::new();
            for (k, v) in rows {
                let tail = &k[prefix.len()..];
                // tail = name_bytes + 0x00 + 8-byte rev_be
                if tail.len() < 9 {
                    continue;
                }
                let sep_pos = tail.len() - 9;
                if tail[sep_pos] != 0 {
                    continue;
                }
                let rev = u64::from_be_bytes(tail[sep_pos + 1..].try_into().unwrap());
                if rev > max_rev {
                    continue;
                }
                let name = String::from_utf8_lossy(&tail[..sep_pos]).to_string();
                let target: Option<InodeId> = from_json(&v)?;
                match layer_latest.get(&name) {
                    Some((prev_rev, _)) if *prev_rev >= rev => {}
                    _ => {
                        layer_latest.insert(name, (rev, target));
                    }
                }
            }
            for (name, (_, target)) in layer_latest {
                merged.insert(name, target);
            }
        }
        Ok(merged)
    }

    fn find_parent_in_chain(
        &self,
        chain: &[(BranchId, u64)],
        target_inode: InodeId,
    ) -> FsResult<Option<InodeId>> {
        // Scan dentries in all layers (correctness helper for rename cycle check).
        // Build effective map of (parent, name) -> Option<InodeId> from oldest to newest.
        let mut effective: BTreeMap<(InodeId, String), Option<InodeId>> = BTreeMap::new();
        for &(bid, max_rev) in chain.iter().rev() {
            let prefix = dentry_branch_prefix(bid);
            let rows = self.kv.scan_prefix(&prefix)?;
            let mut layer: BTreeMap<(InodeId, String), (u64, Option<InodeId>)> = BTreeMap::new();
            for (k, v) in rows {
                let tail = &k[prefix.len()..];
                if tail.len() < 8 + 1 + 8 {
                    continue;
                }
                let parent = InodeId(u64::from_be_bytes(tail[..8].try_into().unwrap()));
                let rest = &tail[8..];
                let sep_pos = rest.len() - 9;
                if rest[sep_pos] != 0 {
                    continue;
                }
                let rev = u64::from_be_bytes(rest[sep_pos + 1..].try_into().unwrap());
                if rev > max_rev {
                    continue;
                }
                let name = String::from_utf8_lossy(&rest[..sep_pos]).to_string();
                let target: Option<InodeId> = from_json(&v)?;
                match layer.get(&(parent, name.clone())) {
                    Some((pr, _)) if *pr >= rev => {}
                    _ => {
                        layer.insert((parent, name), (rev, target));
                    }
                }
            }
            for (key, (_, target)) in layer {
                effective.insert(key, target);
            }
        }
        for ((parent, _), target) in effective {
            if target == Some(target_inode) {
                return Ok(Some(parent));
            }
        }
        Ok(None)
    }
}

impl MetadataEngine for LogicalMvccEngine {
    fn engine_name(&self) -> &'static str {
        self.name
    }

    fn durability_mode(&self) -> DurabilityMode {
        self.kv.durability_mode()
    }

    fn current_revision(&self, branch: BranchId) -> FsResult<u64> {
        Ok(self.load_branch(branch)?.head_rev)
    }

    fn current_epoch(&self, branch: BranchId) -> FsResult<BranchEpoch> {
        Ok(self.load_branch(branch)?.epoch)
    }

    fn get_inode(&self, branch: BranchId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let chain = self.resolve_chain(branch, None)?;
        self.get_inode_at_chain(&chain, id)
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let chain = self.resolve_chain(branch, None)?;
        self.lookup_dentry_at_chain(&chain, parent, name)
    }

    fn readdir(
        &self,
        branch: BranchId,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let chain = self.resolve_chain(branch, None)?;
        let merged = self.collect_dir_entries_at_chain(&chain, dir)?;
        Ok(paginate_dentries(merged, cookie, limit))
    }

    fn is_dir_empty(&self, branch: BranchId, dir: InodeId) -> FsResult<bool> {
        let chain = self.resolve_chain(branch, None)?;
        let merged = self.collect_dir_entries_at_chain(&chain, dir)?;
        Ok(!merged.values().any(|v| v.is_some()))
    }

    fn is_ancestor(
        &self,
        branch: BranchId,
        ancestor: InodeId,
        descendant: InodeId,
    ) -> FsResult<bool> {
        let chain = self.resolve_chain(branch, None)?;
        check_is_ancestor_via_scan(ancestor, descendant, |id| {
            self.find_parent_in_chain(&chain, id)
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
        let mut branch = match self.load_branch(plan.branch_id) {
            Ok(b) => b,
            Err(e) => return TxOutcome::Aborted(e),
        };
        let new_rev = branch.head_rev + 1;
        let chain = match self.resolve_chain(plan.branch_id, None) {
            Ok(c) => c,
            Err(e) => return TxOutcome::Aborted(e),
        };

        let mut puts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for op in &plan.ops {
            match op {
                MetaOp::CreateInode { inode } | MetaOp::UpdateInode { inode } => {
                    match bincode_json(&Some(inode.clone())) {
                        Ok(v) => puts.push((inode_key(plan.branch_id, inode.id, new_rev), v)),
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::DeleteInode { id } => {
                    let none_inode: Option<InodeMeta> = None;
                    match bincode_json(&none_inode) {
                        Ok(v) => puts.push((inode_key(plan.branch_id, *id, new_rev), v)),
                        Err(e) => return TxOutcome::Aborted(e),
                    }
                }
                MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                } => match bincode_json(&Some(*target)) {
                    Ok(v) => puts.push((dentry_key(plan.branch_id, *parent, name, new_rev), v)),
                    Err(e) => return TxOutcome::Aborted(e),
                },
                MetaOp::RemoveDentry { parent, name } => {
                    let none_id: Option<InodeId> = None;
                    match bincode_json(&none_id) {
                        Ok(v) => puts.push((dentry_key(plan.branch_id, *parent, name, new_rev), v)),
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
                    let src_target = match self.lookup_dentry_at_chain(&chain, *src_parent, src_name) {
                        Ok(Some(id)) => id,
                        Ok(None) => return TxOutcome::Aborted(FsError::NotFound),
                        Err(e) => return TxOutcome::Aborted(e),
                    };
                    if let Ok(Some(_)) = self.lookup_dentry_at_chain(&chain, *dst_parent, dst_name) {
                        if !*overwrite {
                            return TxOutcome::Aborted(FsError::AlreadyExists);
                        }
                    }
                    let none_id: Option<InodeId> = None;
                    puts.push((
                        dentry_key(plan.branch_id, *src_parent, src_name, new_rev),
                        bincode_json(&none_id).unwrap(),
                    ));
                    puts.push((
                        dentry_key(plan.branch_id, *dst_parent, dst_name, new_rev),
                        bincode_json(&Some(src_target)).unwrap(),
                    ));
                }
            }
        }
        branch.head_rev = new_rev;
        match bincode_json(&branch) {
            Ok(v) => puts.push((branch_key(plan.branch_id), v)),
            Err(e) => return TxOutcome::Aborted(e),
        }
        match self.kv.apply_batch(puts, vec![]) {
            Ok(()) => TxOutcome::Committed { revision: new_rev },
            Err(e) => TxOutcome::Aborted(e),
        }
    }

    fn create_snapshot(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let b = self.load_branch(branch)?;
        let snap = MvccSnapshot {
            branch,
            rev: b.head_rev,
            base_snapshot: b.base_snapshot,
        };
        let puts = vec![(snapshot_key(snapshot), bincode_json(&snap)?)];
        self.kv.apply_batch(puts, vec![])?;
        Ok(b.head_rev)
    }

    fn create_branch_from_snapshot(
        &self,
        snapshot: SnapshotId,
        new_branch: BranchId,
    ) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let _snap = self.load_snapshot(snapshot)?;
        if self.kv.get(&branch_key(new_branch))?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        let b = MvccBranch {
            head_rev: 0,
            epoch: BranchEpoch(1),
            base_snapshot: Some(snapshot),
        };
        self.kv
            .apply_batch(vec![(branch_key(new_branch), bincode_json(&b)?)], vec![])
    }

    fn rollback_branch(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<BranchEpoch> {
        let _g = self.write_lock.lock();
        let mut b = self.load_branch(branch)?;
        let _snap = self.load_snapshot(snapshot)?;
        b.epoch = BranchEpoch(b.epoch.0 + 1);
        b.head_rev += 1;
        b.base_snapshot = Some(snapshot);
        // Clear branch-local overrides above old base by tombstoning/removing branch-scoped keys.
        let mut deletes = Vec::new();
        for (k, _) in self.kv.scan_prefix(&inode_branch_prefix(branch))? {
            deletes.push(k);
        }
        for (k, _) in self.kv.scan_prefix(&dentry_branch_prefix(branch))? {
            deletes.push(k);
        }
        self.kv
            .apply_batch(vec![(branch_key(branch), bincode_json(&b)?)], deletes)?;
        Ok(b.epoch)
    }

    fn get_snapshot_inode(&self, snapshot: SnapshotId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let snap = self.load_snapshot(snapshot)?;
        let chain = self.resolve_chain(snap.branch, Some(snap.rev))?;
        self.get_inode_at_chain(&chain, id)
    }

    fn lookup_snapshot_dentry(
        &self,
        snapshot: SnapshotId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        let snap = self.load_snapshot(snapshot)?;
        let chain = self.resolve_chain(snap.branch, Some(snap.rev))?;
        self.lookup_dentry_at_chain(&chain, parent, name)
    }

    fn readdir_snapshot(&self, snapshot: SnapshotId, dir: InodeId) -> FsResult<Vec<Dentry>> {
        let snap = self.load_snapshot(snapshot)?;
        let chain = self.resolve_chain(snap.branch, Some(snap.rev))?;
        let merged = self.collect_dir_entries_at_chain(&chain, dir)?;
        Ok(merged
            .into_iter()
            .filter_map(|(name, opt)| opt.map(|inode_id| Dentry { name, inode_id }))
            .collect())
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

fn bincode_json<T: Serialize>(v: &T) -> FsResult<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| FsError::Io(e.to_string()))
}

fn from_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> FsResult<T> {
    serde_json::from_slice(bytes).map_err(|e| FsError::Io(e.to_string()))
}

fn branch_key(b: BranchId) -> Vec<u8> {
    let mut k = b"b/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn snapshot_key(s: SnapshotId) -> Vec<u8> {
    let mut k = b"s/".to_vec();
    k.extend_from_slice(&s.0.to_be_bytes());
    k
}

fn inode_branch_prefix(b: BranchId) -> Vec<u8> {
    let mut k = b"i/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn inode_prefix(b: BranchId, id: InodeId) -> Vec<u8> {
    let mut k = inode_branch_prefix(b);
    k.extend_from_slice(&id.0.to_be_bytes());
    k
}

fn inode_key(b: BranchId, id: InodeId, rev: u64) -> Vec<u8> {
    let mut k = inode_prefix(b, id);
    k.extend_from_slice(&rev.to_be_bytes());
    k
}

fn dentry_branch_prefix(b: BranchId) -> Vec<u8> {
    let mut k = b"d/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn dentry_dir_prefix(b: BranchId, parent: InodeId) -> Vec<u8> {
    let mut k = dentry_branch_prefix(b);
    k.extend_from_slice(&parent.0.to_be_bytes());
    k
}

fn dentry_exact_prefix(b: BranchId, parent: InodeId, name: &str) -> Vec<u8> {
    let mut k = dentry_dir_prefix(b, parent);
    k.extend_from_slice(name.as_bytes());
    k.push(0);
    k
}

fn dentry_key(b: BranchId, parent: InodeId, name: &str, rev: u64) -> Vec<u8> {
    let mut k = dentry_exact_prefix(b, parent, name);
    k.extend_from_slice(&rev.to_be_bytes());
    k
}
