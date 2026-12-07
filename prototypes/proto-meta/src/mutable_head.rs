use parking_lot::Mutex;
use proto_common::{
    BranchEpoch, BranchId, Dentry, DurabilityMode, FsError, FsResult, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, ReaddirCookie, ReaddirPage, SnapshotId, TxOutcome,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::common::{check_is_ancestor_via_scan, make_root_inode, paginate_dentries, validate_plan_against_view};
use crate::kv_backend::TransactionalKv;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MhBranch {
    head_rev: u64,
    epoch: BranchEpoch,
    /// Snapshot IDs on this branch whose copy-on-first-write history is guarded.
    active_snap_watermarks: Vec<(SnapshotId, u64)>,
    /// If branched from a snapshot, records the origin snapshot so untouched keys fall back cleanly.
    base_snapshot: Option<SnapshotId>,
    /// Revision at which each key was last written on this branch head, or None if inherited.
    last_snap_rev: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MhSnapshot {
    origin_branch: BranchId,
    rev: u64,
    base_snapshot: Option<SnapshotId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HeadCell<T> {
    write_rev: u64,
    val: Option<T>, // None = tombstone overriding base_snapshot
}

/// Route C: Mutable Head + Persistent Snapshot Index.
/// Current active lookups and `readdir` probe the flat head directly (`O(1)` lookup, zero history scan),
/// while mutations preserve old values into snapshot history only before overwriting snapshot-protected revisions.
pub struct MutableHeadEngine {
    kv: Arc<dyn TransactionalKv>,
    write_lock: Mutex<()>,
    name: &'static str,
}

impl MutableHeadEngine {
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
        let b = MhBranch {
            head_rev: 1,
            epoch: BranchEpoch(1),
            active_snap_watermarks: Vec::new(),
            base_snapshot: None,
            last_snap_rev: 0,
        };
        let cell = HeadCell {
            write_rev: 1,
            val: Some(make_root_inode()),
        };
        self.kv.apply_batch(
            vec![
                (branch_key(BranchId(0)), to_json(&b)?),
                (head_inode_key(BranchId(0), InodeId(1)), to_json(&cell)?),
            ],
            vec![],
        )
    }

    fn load_branch(&self, branch: BranchId) -> FsResult<MhBranch> {
        let raw = self.kv.get(&branch_key(branch))?.ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    fn load_snapshot(&self, snap: SnapshotId) -> FsResult<MhSnapshot> {
        let raw = self.kv.get(&snapshot_key(snap))?.ok_or(FsError::NotFound)?;
        from_json(&raw)
    }

    fn get_head_inode_cell(&self, branch: BranchId, id: InodeId) -> FsResult<Option<HeadCell<InodeMeta>>> {
        match self.kv.get(&head_inode_key(branch, id))? {
            Some(raw) => Ok(Some(from_json(&raw)?)),
            None => Ok(None),
        }
    }

    fn get_head_dentry_cell(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<HeadCell<InodeId>>> {
        match self.kv.get(&head_dentry_key(branch, parent, name))? {
            Some(raw) => Ok(Some(from_json(&raw)?)),
            None => Ok(None),
        }
    }

    fn resolve_inode(&self, branch: BranchId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        let mut cur_branch = Some(branch);
        let mut via_snap: Option<SnapshotId> = None;
        loop {
            if let Some(sid) = via_snap.take() {
                return self.get_snapshot_inode(sid, id);
            }
            let bid = match cur_branch.take() {
                Some(b) => b,
                None => return Ok(None),
            };
            if let Some(cell) = self.get_head_inode_cell(bid, id)? {
                return Ok(cell.val);
            }
            let b = self.load_branch(bid)?;
            via_snap = b.base_snapshot;
        }
    }

    fn resolve_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        if let Some(cell) = self.get_head_dentry_cell(branch, parent, name)? {
            return Ok(cell.val);
        }
        let b = self.load_branch(branch)?;
        match b.base_snapshot {
            Some(sid) => self.lookup_snapshot_dentry(sid, parent, name),
            None => Ok(None),
        }
    }

    fn collect_head_dir(&self, branch: BranchId, dir: InodeId) -> FsResult<BTreeMap<String, Option<InodeId>>> {
        let b = self.load_branch(branch)?;
        let mut map = if let Some(sid) = b.base_snapshot {
            let entries = self.readdir_snapshot(sid, dir)?;
            entries
                .into_iter()
                .map(|d| (d.name, Some(d.inode_id)))
                .collect()
        } else {
            BTreeMap::new()
        };
        let prefix = head_dentry_dir_prefix(branch, dir);
        for (k, v) in self.kv.scan_prefix(&prefix)? {
            let name = String::from_utf8_lossy(&k[prefix.len()..]).to_string();
            let cell: HeadCell<InodeId> = from_json(&v)?;
            map.insert(name, cell.val);
        }
        Ok(map)
    }

    fn preserve_inode_exact(
        &self,
        branch: BranchId,
        b: &MhBranch,
        id: InodeId,
        puts: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> FsResult<()> {
        if b.active_snap_watermarks.is_empty() {
            return Ok(());
        }
        let (prior_rev, prior_val) = match self.get_head_inode_cell(branch, id)? {
            Some(c) => (c.write_rev, c.val),
            None => {
                let v = match b.base_snapshot {
                    Some(sid) => self.get_snapshot_inode(sid, id)?,
                    None => None,
                };
                (0, v)
            }
        };
        for &(sid, srev) in &b.active_snap_watermarks {
            if prior_rev <= srev {
                let sk = snap_inode_key(sid, id);
                if self.kv.get(&sk)?.is_none() {
                    puts.push((sk, to_json(&prior_val)?));
                }
            }
        }
        Ok(())
    }

    fn preserve_dentry_exact(
        &self,
        branch: BranchId,
        b: &MhBranch,
        parent: InodeId,
        name: &str,
        puts: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> FsResult<()> {
        if b.active_snap_watermarks.is_empty() {
            return Ok(());
        }
        let (prior_rev, prior_val) = match self.get_head_dentry_cell(branch, parent, name)? {
            Some(c) => (c.write_rev, c.val),
            None => {
                let v = match b.base_snapshot {
                    Some(sid) => self.lookup_snapshot_dentry(sid, parent, name)?,
                    None => None,
                };
                (0, v)
            }
        };
        for &(sid, srev) in &b.active_snap_watermarks {
            if prior_rev <= srev {
                let sk = snap_dentry_key(sid, parent, name);
                if self.kv.get(&sk)?.is_none() {
                    puts.push((sk, to_json(&prior_val)?));
                }
            }
        }
        Ok(())
    }

    fn find_parent_on_branch(&self, branch: BranchId, target: InodeId) -> FsResult<Option<InodeId>> {
        let mut effective: BTreeMap<(InodeId, String), Option<InodeId>> = BTreeMap::new();
        let b = self.load_branch(branch)?;
        if let Some(sid) = b.base_snapshot {
            self.collect_all_snap_dentries(sid, &mut effective)?;
        }
        let prefix = head_dentry_branch_prefix(branch);
        for (k, v) in self.kv.scan_prefix(&prefix)? {
            let tail = &k[prefix.len()..];
            if tail.len() < 8 {
                continue;
            }
            let parent = InodeId(u64::from_be_bytes(tail[..8].try_into().unwrap()));
            let name = String::from_utf8_lossy(&tail[8..]).to_string();
            let cell: HeadCell<InodeId> = from_json(&v)?;
            effective.insert((parent, name), cell.val);
        }
        for ((p, _), t) in effective {
            if t == Some(target) {
                return Ok(Some(p));
            }
        }
        Ok(None)
    }

    fn collect_all_snap_dentries(
        &self,
        snap: SnapshotId,
        out: &mut BTreeMap<(InodeId, String), Option<InodeId>>,
    ) -> FsResult<()> {
        let s = self.load_snapshot(snap)?;
        if let Some(base) = s.base_snapshot {
            self.collect_all_snap_dentries(base, out)?;
        }
        // Snapshot holds head entries of origin_branch overwritten after s.rev in snap_dentry,
        // plus any head entries with write_rev <= s.rev.
        let prefix = head_dentry_branch_prefix(s.origin_branch);
        for (k, v) in self.kv.scan_prefix(&prefix)? {
            let tail = &k[prefix.len()..];
            if tail.len() < 8 {
                continue;
            }
            let parent = InodeId(u64::from_be_bytes(tail[..8].try_into().unwrap()));
            let name = String::from_utf8_lossy(&tail[8..]).to_string();
            let cell: HeadCell<InodeId> = from_json(&v)?;
            if cell.write_rev <= s.rev {
                out.insert((parent, name), cell.val);
            }
        }
        let sprefix = snap_dentry_branch_prefix(snap);
        for (k, v) in self.kv.scan_prefix(&sprefix)? {
            let tail = &k[sprefix.len()..];
            if tail.len() < 8 {
                continue;
            }
            let parent = InodeId(u64::from_be_bytes(tail[..8].try_into().unwrap()));
            let name = String::from_utf8_lossy(&tail[8..]).to_string();
            let val: Option<InodeId> = from_json(&v)?;
            out.insert((parent, name), val);
        }
        Ok(())
    }
}

#[allow(dead_code)]
trait UnusedHelper {
    fn into_dummy_branch(self, b: &MhBranch) -> BranchId;
}
impl UnusedHelper for SnapshotId {
    fn into_dummy_branch(self, _b: &MhBranch) -> BranchId {
        BranchId(0)
    }
}

impl MetadataEngine for MutableHeadEngine {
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
        self.resolve_inode(branch, id)
    }

    fn lookup_dentry(
        &self,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        self.resolve_dentry(branch, parent, name)
    }

    fn readdir(
        &self,
        branch: BranchId,
        dir: InodeId,
        cookie: Option<&ReaddirCookie>,
        limit: usize,
    ) -> FsResult<ReaddirPage> {
        let map = self.collect_head_dir(branch, dir)?;
        Ok(paginate_dentries(map, cookie, limit))
    }

    fn is_dir_empty(&self, branch: BranchId, dir: InodeId) -> FsResult<bool> {
        let map = self.collect_head_dir(branch, dir)?;
        Ok(!map.values().any(|v| v.is_some()))
    }

    fn is_ancestor(
        &self,
        branch: BranchId,
        ancestor: InodeId,
        descendant: InodeId,
    ) -> FsResult<bool> {
        check_is_ancestor_via_scan(ancestor, descendant, |id| {
            self.find_parent_on_branch(branch, id)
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
        let mut b = match self.load_branch(plan.branch_id) {
            Ok(b) => b,
            Err(e) => return TxOutcome::Aborted(e),
        };
        let new_rev = b.head_rev + 1;
        let mut puts = Vec::new();

        // Track intra-plan dentry mutations for Rename.
        let mut local_dentries: BTreeMap<(InodeId, String), Option<InodeId>> = BTreeMap::new();

        for op in &plan.ops {
            match op {
                MetaOp::CreateInode { inode } | MetaOp::UpdateInode { inode } => {
                    if let Err(e) = self.preserve_inode_exact(plan.branch_id, &b, inode.id, &mut puts) {
                        return TxOutcome::Aborted(e);
                    }
                    let cell = HeadCell {
                        write_rev: new_rev,
                        val: Some(inode.clone()),
                    };
                    puts.push((head_inode_key(plan.branch_id, inode.id), to_json(&cell).unwrap()));
                }
                MetaOp::DeleteInode { id } => {
                    if let Err(e) = self.preserve_inode_exact(plan.branch_id, &b, *id, &mut puts) {
                        return TxOutcome::Aborted(e);
                    }
                    let cell: HeadCell<InodeMeta> = HeadCell {
                        write_rev: new_rev,
                        val: None,
                    };
                    puts.push((head_inode_key(plan.branch_id, *id), to_json(&cell).unwrap()));
                }
                MetaOp::PutDentry {
                    parent,
                    name,
                    target,
                } => {
                    if let Err(e) =
                        self.preserve_dentry_exact(plan.branch_id, &b, *parent, name, &mut puts)
                    {
                        return TxOutcome::Aborted(e);
                    }
                    let cell = HeadCell {
                        write_rev: new_rev,
                        val: Some(*target),
                    };
                    puts.push((
                        head_dentry_key(plan.branch_id, *parent, name),
                        to_json(&cell).unwrap(),
                    ));
                    local_dentries.insert((*parent, name.clone()), Some(*target));
                }
                MetaOp::RemoveDentry { parent, name } => {
                    if let Err(e) =
                        self.preserve_dentry_exact(plan.branch_id, &b, *parent, name, &mut puts)
                    {
                        return TxOutcome::Aborted(e);
                    }
                    let cell: HeadCell<InodeId> = HeadCell {
                        write_rev: new_rev,
                        val: None,
                    };
                    puts.push((
                        head_dentry_key(plan.branch_id, *parent, name),
                        to_json(&cell).unwrap(),
                    ));
                    local_dentries.insert((*parent, name.clone()), None);
                }
                MetaOp::Rename {
                    src_parent,
                    src_name,
                    dst_parent,
                    dst_name,
                    overwrite,
                } => {
                    let src_target = match local_dentries.get(&(*src_parent, src_name.clone())) {
                        Some(v) => *v,
                        None => match self.resolve_dentry(plan.branch_id, *src_parent, src_name) {
                            Ok(v) => v,
                            Err(e) => return TxOutcome::Aborted(e),
                        },
                    };
                    let Some(target_id) = src_target else {
                        return TxOutcome::Aborted(FsError::NotFound);
                    };
                    let dst_existing = match local_dentries.get(&(*dst_parent, dst_name.clone())) {
                        Some(v) => *v,
                        None => match self.resolve_dentry(plan.branch_id, *dst_parent, dst_name) {
                            Ok(v) => v,
                            Err(e) => return TxOutcome::Aborted(e),
                        },
                    };
                    if dst_existing.is_some() && !*overwrite {
                        return TxOutcome::Aborted(FsError::AlreadyExists);
                    }
                    if let Err(e) =
                        self.preserve_dentry_exact(plan.branch_id, &b, *src_parent, src_name, &mut puts)
                    {
                        return TxOutcome::Aborted(e);
                    }
                    if let Err(e) =
                        self.preserve_dentry_exact(plan.branch_id, &b, *dst_parent, dst_name, &mut puts)
                    {
                        return TxOutcome::Aborted(e);
                    }
                    let rem_cell: HeadCell<InodeId> = HeadCell {
                        write_rev: new_rev,
                        val: None,
                    };
                    let put_cell = HeadCell {
                        write_rev: new_rev,
                        val: Some(target_id),
                    };
                    puts.push((
                        head_dentry_key(plan.branch_id, *src_parent, src_name),
                        to_json(&rem_cell).unwrap(),
                    ));
                    puts.push((
                        head_dentry_key(plan.branch_id, *dst_parent, dst_name),
                        to_json(&put_cell).unwrap(),
                    ));
                    local_dentries.insert((*src_parent, src_name.clone()), None);
                    local_dentries.insert((*dst_parent, dst_name.clone()), Some(target_id));
                }
            }
        }
        b.head_rev = new_rev;
        puts.push((branch_key(plan.branch_id), to_json(&b).unwrap()));
        match self.kv.apply_batch(puts, vec![]) {
            Ok(()) => TxOutcome::Committed { revision: new_rev },
            Err(e) => TxOutcome::Aborted(e),
        }
    }

    fn create_snapshot(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<u64> {
        let _g = self.write_lock.lock();
        let mut b = self.load_branch(branch)?;
        let snap = MhSnapshot {
            origin_branch: branch,
            rev: b.head_rev,
            base_snapshot: b.base_snapshot,
        };
        b.active_snap_watermarks.push((snapshot, b.head_rev));
        b.last_snap_rev = b.head_rev;
        self.kv.apply_batch(
            vec![
                (snapshot_key(snapshot), to_json(&snap)?),
                (branch_key(branch), to_json(&b)?),
            ],
            vec![],
        )?;
        Ok(b.head_rev)
    }

    fn create_branch_from_snapshot(
        &self,
        snapshot: SnapshotId,
        new_branch: BranchId,
    ) -> FsResult<()> {
        let _g = self.write_lock.lock();
        let _s = self.load_snapshot(snapshot)?;
        if self.kv.get(&branch_key(new_branch))?.is_some() {
            return Err(FsError::AlreadyExists);
        }
        let b = MhBranch {
            head_rev: 0,
            epoch: BranchEpoch(1),
            active_snap_watermarks: Vec::new(),
            base_snapshot: Some(snapshot),
            last_snap_rev: 0,
        };
        self.kv
            .apply_batch(vec![(branch_key(new_branch), to_json(&b)?)], vec![])
    }

    fn rollback_branch(&self, branch: BranchId, snapshot: SnapshotId) -> FsResult<BranchEpoch> {
        let _g = self.write_lock.lock();
        let mut b = self.load_branch(branch)?;
        let _s = self.load_snapshot(snapshot)?;
        // First preserve any existing head entries needed by active snapshots on this branch!
        let mut puts = Vec::new();
        for (k, v) in self.kv.scan_prefix(&head_inode_branch_prefix(branch))? {
            let id = InodeId(u64::from_be_bytes(
                k[head_inode_branch_prefix(branch).len()..].try_into().unwrap(),
            ));
            let cell: HeadCell<InodeMeta> = from_json(&v)?;
            for &(sid, srev) in &b.active_snap_watermarks {
                if cell.write_rev <= srev {
                    let sk = snap_inode_key(sid, id);
                    if self.kv.get(&sk)?.is_none() {
                        puts.push((sk, to_json(&cell.val)?));
                    }
                }
            }
        }
        let den_prefix = head_dentry_branch_prefix(branch);
        for (k, v) in self.kv.scan_prefix(&den_prefix)? {
            let tail = &k[den_prefix.len()..];
            let parent = InodeId(u64::from_be_bytes(tail[..8].try_into().unwrap()));
            let name = String::from_utf8_lossy(&tail[8..]).to_string();
            let cell: HeadCell<InodeId> = from_json(&v)?;
            for &(sid, srev) in &b.active_snap_watermarks {
                if cell.write_rev <= srev {
                    let sk = snap_dentry_key(sid, parent, &name);
                    if self.kv.get(&sk)?.is_none() {
                        puts.push((sk, to_json(&cell.val)?));
                    }
                }
            }
        }

        let mut deletes = Vec::new();
        for (k, _) in self.kv.scan_prefix(&head_inode_branch_prefix(branch))? {
            deletes.push(k);
        }
        for (k, _) in self.kv.scan_prefix(&head_dentry_branch_prefix(branch))? {
            deletes.push(k);
        }

        b.epoch = BranchEpoch(b.epoch.0 + 1);
        b.head_rev += 1;
        b.base_snapshot = Some(snapshot);
        b.active_snap_watermarks.clear();
        puts.push((branch_key(branch), to_json(&b)?));
        self.kv.apply_batch(puts, deletes)?;
        Ok(b.epoch)
    }

    fn get_snapshot_inode(&self, snapshot: SnapshotId, id: InodeId) -> FsResult<Option<InodeMeta>> {
        if let Some(raw) = self.kv.get(&snap_inode_key(snapshot, id))? {
            return from_json(&raw);
        }
        let s = self.load_snapshot(snapshot)?;
        if let Some(cell) = self.get_head_inode_cell(s.origin_branch, id)? {
            if cell.write_rev <= s.rev {
                return Ok(cell.val);
            }
        }
        match s.base_snapshot {
            Some(base) => self.get_snapshot_inode(base, id),
            None => Ok(None),
        }
    }

    fn lookup_snapshot_dentry(
        &self,
        snapshot: SnapshotId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<Option<InodeId>> {
        if let Some(raw) = self.kv.get(&snap_dentry_key(snapshot, parent, name))? {
            return from_json(&raw);
        }
        let s = self.load_snapshot(snapshot)?;
        if let Some(cell) = self.get_head_dentry_cell(s.origin_branch, parent, name)? {
            if cell.write_rev <= s.rev {
                return Ok(cell.val);
            }
        }
        match s.base_snapshot {
            Some(base) => self.lookup_snapshot_dentry(base, parent, name),
            None => Ok(None),
        }
    }

    fn readdir_snapshot(&self, snapshot: SnapshotId, dir: InodeId) -> FsResult<Vec<Dentry>> {
        let s = self.load_snapshot(snapshot)?;
        let mut map: BTreeMap<String, Option<InodeId>> = if let Some(base) = s.base_snapshot {
            self.readdir_snapshot(base, dir)?
                .into_iter()
                .map(|d| (d.name, Some(d.inode_id)))
                .collect()
        } else {
            BTreeMap::new()
        };
        let hprefix = head_dentry_dir_prefix(s.origin_branch, dir);
        for (k, v) in self.kv.scan_prefix(&hprefix)? {
            let name = String::from_utf8_lossy(&k[hprefix.len()..]).to_string();
            let cell: HeadCell<InodeId> = from_json(&v)?;
            if cell.write_rev <= s.rev {
                map.insert(name, cell.val);
            }
        }
        let sprefix = snap_dentry_dir_prefix(snapshot, dir);
        for (k, v) in self.kv.scan_prefix(&sprefix)? {
            let name = String::from_utf8_lossy(&k[sprefix.len()..]).to_string();
            let val: Option<InodeId> = from_json(&v)?;
            map.insert(name, val);
        }
        Ok(map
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

fn to_json<T: Serialize>(v: &T) -> FsResult<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| FsError::Io(e.to_string()))
}

fn from_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> FsResult<T> {
    serde_json::from_slice(bytes).map_err(|e| FsError::Io(e.to_string()))
}

fn branch_key(b: BranchId) -> Vec<u8> {
    let mut k = b"mb/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn snapshot_key(s: SnapshotId) -> Vec<u8> {
    let mut k = b"ms/".to_vec();
    k.extend_from_slice(&s.0.to_be_bytes());
    k
}

fn head_inode_branch_prefix(b: BranchId) -> Vec<u8> {
    let mut k = b"mhi/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn head_inode_key(b: BranchId, id: InodeId) -> Vec<u8> {
    let mut k = head_inode_branch_prefix(b);
    k.extend_from_slice(&id.0.to_be_bytes());
    k
}

fn head_dentry_branch_prefix(b: BranchId) -> Vec<u8> {
    let mut k = b"mhd/".to_vec();
    k.extend_from_slice(&b.0.to_be_bytes());
    k
}

fn head_dentry_dir_prefix(b: BranchId, dir: InodeId) -> Vec<u8> {
    let mut k = head_dentry_branch_prefix(b);
    k.extend_from_slice(&dir.0.to_be_bytes());
    k
}

fn head_dentry_key(b: BranchId, parent: InodeId, name: &str) -> Vec<u8> {
    let mut k = head_dentry_dir_prefix(b, parent);
    k.extend_from_slice(name.as_bytes());
    k
}

fn snap_inode_key(s: SnapshotId, id: InodeId) -> Vec<u8> {
    let mut k = b"msi/".to_vec();
    k.extend_from_slice(&s.0.to_be_bytes());
    k.extend_from_slice(&id.0.to_be_bytes());
    k
}

fn snap_dentry_branch_prefix(s: SnapshotId) -> Vec<u8> {
    let mut k = b"msd/".to_vec();
    k.extend_from_slice(&s.0.to_be_bytes());
    k
}

fn snap_dentry_dir_prefix(s: SnapshotId, dir: InodeId) -> Vec<u8> {
    let mut k = snap_dentry_branch_prefix(s);
    k.extend_from_slice(&dir.0.to_be_bytes());
    k
}

fn snap_dentry_key(s: SnapshotId, parent: InodeId, name: &str) -> Vec<u8> {
    let mut k = snap_dentry_dir_prefix(s, parent);
    k.extend_from_slice(name.as_bytes());
    k
}
