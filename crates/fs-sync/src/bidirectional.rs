use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BlobId, BlobState, BranchEpoch, BranchId,
    ChangeSummary, CommitId, CommitTreeExport, ConflictPolicy, DurabilityMode, ExtentEntry,
    FsError, FsResult, Generation, INLINE_THRESHOLD_DEFAULT, InodeId, InodeMeta, LeaseGuard,
    LogicalLineageId, MergeSessionId, MetaOp, MutationPlan, NodeKind, NoopAuditSink,
    ObjectRecord, OperationId, ReadCheck, ReserveClass, ROOT_INODE_ID, SharedAuditSink,
    SharedBlobStore, SharedMetadataStore, SyncAnchor, VolumeId,
};
use serde::{Deserialize, Serialize};

use crate::checkpoint::InMemorySyncCheckpointStore;
use crate::diff::{materialize_commit_tree, read_inode_bytes};
use crate::engine::{SyncEngine, SyncOptions, SyncReceipt};
use crate::merge::{ConflictResolution, MergeDriverRegistry, MergeEngine, find_lca};
use crate::transport::{SyncNegotiationRequest, SyncTransport};

pub type LeaseGuardValidator = Arc<dyn Fn(&LeaseGuard) -> FsResult<()> + Send + Sync>;

/// Result of comparing local and remote commit DAGs (`SYN-009`, `SYN-010`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DivergenceState {
    InSync,
    FastForwardLocal {
        local_head: CommitId,
        remote_head: CommitId,
    },
    FastForwardRemote {
        local_head: CommitId,
        remote_head: CommitId,
    },
    Diverged {
        lca: CommitId,
        local_head: CommitId,
        remote_head: CommitId,
    },
}

/// Options governing a bidirectional sync pass (`SYN-009`, `SYN-010`, `VER-012`).
#[derive(Clone)]
pub struct BidirectionalSyncOptions {
    pub conflict_policy: ConflictPolicy,
    pub sync_options: SyncOptions,
    pub device_id: String,
    pub local_lease: Option<LeaseGuard>,
    pub remote_lease: Option<LeaseGuard>,
    pub lease_validator: Option<LeaseGuardValidator>,
    pub inline_threshold: usize,
}

impl Default for BidirectionalSyncOptions {
    fn default() -> Self {
        Self {
            conflict_policy: ConflictPolicy::FailAndStage,
            sync_options: SyncOptions::default(),
            device_id: "device-local".to_string(),
            local_lease: None,
            remote_lease: None,
            lease_validator: None,
            inline_threshold: INLINE_THRESHOLD_DEFAULT,
        }
    }
}

/// Receipt returned by [`BidirectionalSyncEngine::sync_bidirectional`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BidirectionalSyncOutcome {
    pub state: DivergenceState,
    pub published_commit: Option<CommitId>,
    pub staged_session_id: Option<MergeSessionId>,
    pub conflicts_count: usize,
    pub conflict_copies: Vec<String>,
    pub local_receipt: Option<SyncReceipt>,
    pub remote_receipt: Option<SyncReceipt>,
    pub synced_anchors: bool,
}

/// Bidirectional multi-device synchronization & cross-device conflict merger (`SYN-009`, `SYN-010`, `VER-012`).
pub struct BidirectionalSyncEngine {
    local_meta: SharedMetadataStore,
    local_blob: SharedBlobStore,
    drivers: MergeDriverRegistry,
    audit: SharedAuditSink,
}

impl BidirectionalSyncEngine {
    pub fn new(local_meta: SharedMetadataStore, local_blob: SharedBlobStore) -> Self {
        Self {
            local_meta,
            local_blob,
            drivers: MergeDriverRegistry::new(),
            audit: Arc::new(NoopAuditSink),
        }
    }

    pub fn with_drivers(mut self, drivers: MergeDriverRegistry) -> Self {
        self.drivers = drivers;
        self
    }

    pub fn with_audit_sink(mut self, audit: SharedAuditSink) -> Self {
        self.audit = audit;
        self
    }

    pub fn local_meta(&self) -> &SharedMetadataStore {
        &self.local_meta
    }

    pub fn local_blob(&self) -> &SharedBlobStore {
        &self.local_blob
    }

    fn validate_leases(&self, opts: &BidirectionalSyncOptions) -> FsResult<()> {
        if let Some(ref validator) = opts.lease_validator {
            if let Some(ref lg) = opts.local_lease {
                validator(lg)?;
            }
            if let Some(ref rg) = opts.remote_lease {
                validator(rg)?;
            }
        }
        Ok(())
    }

    /// Pulls missing commits and blobs from `remote` into `local_meta`/`local_blob`
    /// without advancing `local_branch` HEAD (`INV-015`). Returns the local `CommitId`
    /// corresponding to `remote_head` and the original remote `CommitId`.
    fn import_remote_history(
        &self,
        local_volume: VolumeId,
        local_branch: BranchId,
        remote: &dyn SyncTransport,
        remote_head: CommitId,
    ) -> FsResult<CommitId> {
        let existing_commits = self.local_meta.list_commits(local_volume)?;
        let mut lineage_to_local: HashMap<LogicalLineageId, CommitId> = HashMap::new();
        let mut local_ids: HashSet<CommitId> = HashSet::new();
        for c in existing_commits {
            local_ids.insert(c.id);
            lineage_to_local.insert(c.lineage_id, c.id);
        }

        // BFS from remote_head backwards to discover commits absent locally.
        let mut visited: HashSet<CommitId> = HashSet::new();
        let mut queue: VecDeque<CommitId> = VecDeque::new();
        let mut fetched: HashMap<CommitId, CommitTreeExport> = HashMap::new();
        let mut commit_map: HashMap<CommitId, CommitId> = HashMap::new();

        queue.push_back(remote_head);
        while let Some(rcid) = queue.pop_front() {
            if !visited.insert(rcid) {
                continue;
            }
            let exp = remote.target_fetch_commit_tree(rcid)?;
            if let Some(&mapped_local) = lineage_to_local.get(&exp.node.lineage_id) {
                commit_map.insert(rcid, mapped_local);
                continue;
            }
            if local_ids.contains(&rcid) {
                // Only treat same CommitId as shared if lineage matches (handled above),
                // otherwise we will allocate a fresh local CommitId upon import.
            }
            for &p in &exp.node.parents {
                if !visited.contains(&p) {
                    queue.push_back(p);
                }
            }
            fetched.insert(rcid, exp);
        }

        if let Some(&mapped) = commit_map.get(&remote_head) {
            return Ok(mapped);
        }

        // Topological sort (parents before children)
        let mut ordered: Vec<CommitId> = Vec::new();
        let mut perm_mark: HashSet<CommitId> = HashSet::new();
        let mut temp_mark: HashSet<CommitId> = HashSet::new();
        fn visit(
            cid: CommitId,
            fetched: &HashMap<CommitId, CommitTreeExport>,
            perm: &mut HashSet<CommitId>,
            temp: &mut HashSet<CommitId>,
            out: &mut Vec<CommitId>,
        ) -> FsResult<()> {
            if perm.contains(&cid) || !fetched.contains_key(&cid) {
                return Ok(());
            }
            if !temp.insert(cid) {
                return Err(FsError::CorruptionDetected(
                    "cycle in remote commit DAG".into(),
                ));
            }
            for &p in &fetched[&cid].node.parents {
                visit(p, fetched, perm, temp, out)?;
            }
            temp.remove(&cid);
            perm.insert(cid);
            out.push(cid);
            Ok(())
        }
        visit(
            remote_head,
            &fetched,
            &mut perm_mark,
            &mut temp_mark,
            &mut ordered,
        )?;

        // Build content-hash index of existing local published blobs for deduplicating transfers.
        let mut local_hash_index: HashMap<[u8; 32], BlobId> = HashMap::new();
        for obj in self.local_meta.list_objects()? {
            if obj.state == BlobState::Published {
                if let Some(h) = obj.content_hash {
                    local_hash_index.insert(h, obj.blob_id);
                }
            }
        }
        let mut remote_to_local_blob: HashMap<BlobId, BlobId> = HashMap::new();

        for rcid in ordered {
            let mut exp = fetched
                .remove(&rcid)
                .ok_or(FsError::NotFound)?;
            exp.node.volume_id = local_volume;
            exp.node.branch_id = local_branch;
            for p in &mut exp.node.parents {
                if let Some(&mapped_p) = commit_map.get(p) {
                    *p = mapped_p;
                }
            }
            let target_cid = if local_ids.contains(&exp.node.id) {
                CommitId(self.local_meta.allocate_ids(1)?)
            } else {
                exp.node.id
            };
            commit_map.insert(rcid, target_cid);
            exp.node.id = target_cid;

            // Fetch any missing blobs referenced by this commit snapshot
            let mut max_ino = 0u64;
            for inode in &mut exp.inodes {
                max_ino = max_ino.max(inode.id.0);
                for ext in &mut inode.extents {
                    if let Some(&mapped_bid) = remote_to_local_blob.get(&ext.blob_id) {
                        ext.blob_id = mapped_bid;
                        continue;
                    }
                    let bytes = remote.fetch_blob(ext.blob_id)?;
                    let digest = *blake3::hash(&bytes).as_bytes();
                    let local_bid = if let Some(&existing) = local_hash_index.get(&digest) {
                        existing
                    } else {
                        let new_bid = self.local_blob.allocate_blob_id();
                        let loc = self.local_blob.write_blob(
                            new_bid,
                            &bytes,
                            ReserveClass::UserWrite,
                        )?;
                        self.local_blob.sync_staged()?;
                        self.local_meta.put_object(ObjectRecord {
                            blob_id: new_bid,
                            state: BlobState::Published,
                            location: loc,
                            size: bytes.len() as u64,
                            exclusive_workspace_id: None,
                            created_rev: 0,
                            storage_tier: Default::default(),
                            content_hash: Some(digest),
                            security_domain: None,
                        })?;
                        local_hash_index.insert(digest, new_bid);
                        new_bid
                    };
                    remote_to_local_blob.insert(ext.blob_id, local_bid);
                    ext.blob_id = local_bid;
                }
            }

            self.local_meta.import_commit_snapshot(exp)?;
            local_ids.insert(target_cid);
            let probe = self.local_meta.allocate_ids(1)?;
            if probe <= max_ino {
                let _ = self.local_meta.allocate_ids(max_ino - probe + 1)?;
            }
        }

        commit_map
            .get(&remote_head)
            .copied()
            .ok_or(FsError::NotFound)
    }

    fn update_local_anchor(
        &self,
        volume_id: VolumeId,
        commit_id: CommitId,
        label: &str,
    ) -> FsResult<()> {
        let existing = self
            .local_meta
            .list_sync_anchors(volume_id)?
            .into_iter()
            .find(|a| a.label == label);
        let anchor_id = match existing {
            Some(a) => a.anchor_id,
            None => self.local_meta.allocate_ids(1)?,
        };
        self.local_meta.register_sync_anchor(SyncAnchor {
            anchor_id,
            volume_id,
            commit_id,
            label: label.to_string(),
        })
    }

    /// Executes a bidirectional sync cycle between `local_branch` and `remote_branch`
    /// (`SYN-009`, `SYN-010`, `VER-012`, `INV-015`, `INV-016`).
    pub fn sync_bidirectional(
        &self,
        local_branch: BranchId,
        remote: &dyn SyncTransport,
        remote_branch: BranchId,
        opts: BidirectionalSyncOptions,
        now_ns: u64,
    ) -> FsResult<BidirectionalSyncOutcome> {
        self.validate_leases(&opts)?;

        let local_b = self
            .local_meta
            .get_branch(local_branch)?
            .ok_or(FsError::NotFound)?;
        let remote_b = remote.fetch_branch_meta(remote_branch)?;

        let anchor_label = opts.sync_options.anchor_label.clone().unwrap_or_else(|| {
            format!("bidir:vol{}:br{}", local_b.volume_id.0, remote_branch.0)
        });

        let local_head_node = self
            .local_meta
            .get_commit(local_b.head_commit)?
            .ok_or(FsError::NotFound)?;
        let remote_neg = remote.target_negotiate(SyncNegotiationRequest {
            target_branch: remote_branch,
            source_volume: local_b.volume_id,
            source_head: local_b.head_commit,
            anchor_label: Some(anchor_label.clone()),
            known_source_commits: vec![local_b.head_commit],
        })?;
        let remote_head_raw = remote_neg.target_head;

        let imported_remote_head = self.import_remote_history(
            local_b.volume_id,
            local_branch,
            remote,
            remote_head_raw,
        )?;

        if imported_remote_head == local_b.head_commit {
            let _ = local_head_node;
            return Ok(BidirectionalSyncOutcome {
                state: DivergenceState::InSync,
                published_commit: None,
                staged_session_id: None,
                conflicts_count: 0,
                conflict_copies: Vec::new(),
                local_receipt: None,
                remote_receipt: None,
                synced_anchors: true,
            });
        }

        let lca = find_lca(
            self.local_meta.as_ref(),
            local_b.head_commit,
            imported_remote_head,
        )?
        .ok_or_else(|| {
            FsError::SyncDiverged(format!(
                "branches {:?} and {:?} share no common ancestor",
                local_branch, remote_branch
            ))
        })?;

        // Case 1: Local is strict ancestor of remote -> fast-forward local
        if lca == local_b.head_commit {
            self.validate_leases(&opts)?;
            let updated = self.local_meta.advance_branch_head_checked(
                local_branch,
                local_b.head_commit,
                local_b.epoch,
                imported_remote_head,
                ChangeSummary::default(),
                now_ns,
            )?;
            self.update_local_anchor(local_b.volume_id, updated.head_commit, &anchor_label)?;
            return Ok(BidirectionalSyncOutcome {
                state: DivergenceState::FastForwardLocal {
                    local_head: local_b.head_commit,
                    remote_head: remote_head_raw,
                },
                published_commit: Some(updated.head_commit),
                staged_session_id: None,
                conflicts_count: 0,
                conflict_copies: Vec::new(),
                local_receipt: None,
                remote_receipt: None,
                synced_anchors: true,
            });
        }

        // Case 2: Remote is strict ancestor of local -> fast-forward remote via SyncEngine
        if lca == imported_remote_head {
            self.validate_leases(&opts)?;
            let mut push_opts = opts.sync_options.clone();
            push_opts.anchor_label = Some(anchor_label.clone());
            push_opts.sync_id = format!("{}-ff-remote-{}", opts.sync_options.sync_id, now_ns);
            let engine = SyncEngine::new(
                Arc::clone(&self.local_meta),
                Arc::clone(&self.local_blob),
            )
            .with_audit_sink(Arc::clone(&self.audit));
            let receipt = engine.sync_commit(
                local_b.head_commit,
                remote,
                remote_branch,
                push_opts,
                now_ns,
            )?;
            self.update_local_anchor(local_b.volume_id, local_b.head_commit, &anchor_label)?;
            return Ok(BidirectionalSyncOutcome {
                state: DivergenceState::FastForwardRemote {
                    local_head: local_b.head_commit,
                    remote_head: remote_head_raw,
                },
                published_commit: Some(local_b.head_commit),
                staged_session_id: None,
                conflicts_count: 0,
                conflict_copies: Vec::new(),
                local_receipt: None,
                remote_receipt: Some(receipt),
                synced_anchors: true,
            });
        }

        // Case 3: Diverged -> 3-way merge
        let div_state = DivergenceState::Diverged {
            lca,
            local_head: local_b.head_commit,
            remote_head: remote_head_raw,
        };
        let merge = MergeEngine::new(
            Arc::clone(&self.local_meta),
            Arc::clone(&self.local_blob),
        )
        .with_drivers(self.drivers.clone())
        .with_audit_sink(Arc::clone(&self.audit))
        .with_inline_threshold(opts.inline_threshold);

        let session = merge.begin_merge(local_branch, imported_remote_head, now_ns)?;
        if !session.conflicts.is_empty() {
            match opts.conflict_policy {
                ConflictPolicy::FailAndStage | ConflictPolicy::AutoMergeOrStage => {
                    // INV-015 / INV-016: preserve both peer heads untouched and keep staged session.
                    let mut ev = AuditEvent::new(
                        AuditAction::MergeBegin,
                        AuditOutcome::Denied,
                        "bidirectional-sync",
                        format!(
                            "staged {} conflict(s) on {:?} under {:?}",
                            session.conflicts.len(),
                            local_branch,
                            opts.conflict_policy
                        ),
                        now_ns,
                    );
                    ev.volume_id = Some(local_b.volume_id);
                    ev.branch_id = Some(local_branch);
                    let _ = self.audit.record(ev);
                    return Ok(BidirectionalSyncOutcome {
                        state: div_state,
                        published_commit: None,
                        staged_session_id: Some(session.session_id),
                        conflicts_count: session.conflicts.len(),
                        conflict_copies: Vec::new(),
                        local_receipt: None,
                        remote_receipt: None,
                        synced_anchors: false,
                    });
                }
                ConflictPolicy::OursWins => {
                    for c in &session.conflicts {
                        merge.resolve_conflict(
                            session.session_id,
                            &c.path,
                            ConflictResolution::Driver("ours".into()),
                        )?;
                    }
                }
                ConflictPolicy::TheirsWins => {
                    for c in &session.conflicts {
                        merge.resolve_conflict(
                            session.session_id,
                            &c.path,
                            ConflictResolution::Driver("theirs".into()),
                        )?;
                    }
                }
                ConflictPolicy::DuplicateConflictCopy => {
                    // Keep ours at original path; we materialize conflict copies immediately after commit_merge.
                    for c in &session.conflicts {
                        merge.resolve_conflict(
                            session.session_id,
                            &c.path,
                            ConflictResolution::Driver("ours".into()),
                        )?;
                    }
                }
            }
        }

        self.validate_leases(&opts)?;
        let merged_commit = merge.commit_merge(
            session.session_id,
            Some(format!(
                "bidirectional merge ({}, policy={:?})",
                opts.device_id, opts.conflict_policy
            )),
            now_ns,
        )?;

        let mut conflict_copies = Vec::new();
        let final_commit = if opts.conflict_policy == ConflictPolicy::DuplicateConflictCopy
            && !session.conflicts.is_empty()
        {
            let remote_tree =
                materialize_commit_tree(self.local_meta.as_ref(), imported_remote_head)?;
            let short_cid = format!("c{}", remote_head_raw.0);
            let mut copy_items: Vec<(String, Vec<u8>)> = Vec::new();
            for c in &session.conflicts {
                if let Some(node) = remote_tree.nodes.get(&c.path) {
                    if node.meta.kind == NodeKind::File {
                        let bytes = read_inode_bytes(
                            self.local_meta.as_ref(),
                            self.local_blob.as_ref(),
                            &node.meta,
                        )?;
                        let copy_path = format!(
                            "{}.conflict-{}-{}",
                            c.path, opts.device_id, short_cid
                        );
                        copy_items.push((copy_path, bytes));
                    }
                }
            }
            if copy_items.is_empty() {
                merged_commit.id
            } else {
                let b_after = self
                    .local_meta
                    .get_branch(local_branch)?
                    .ok_or(FsError::NotFound)?;
                self.materialize_conflict_copies(
                    local_branch,
                    b_after.epoch,
                    &copy_items,
                    opts.inline_threshold,
                    now_ns,
                )?;
                for (p, _) in &copy_items {
                    conflict_copies.push(p.clone());
                }
                let pub_c = self.local_meta.publish_commit(
                    local_branch,
                    Some("duplicate conflict copies".into()),
                    ChangeSummary {
                        touched_paths: conflict_copies.clone(),
                        created: conflict_copies.len() as u64,
                        ..Default::default()
                    },
                    now_ns,
                )?;
                pub_c.id
            }
        } else {
            merged_commit.id
        };

        // Push the converged commit to remote (checking remote_branch expected head/epoch).
        self.validate_leases(&opts)?;
        let _ = remote_b;
        let mut push_opts = opts.sync_options.clone();
        push_opts.anchor_label = Some(anchor_label.clone());
        push_opts.sync_id = format!("{}-merge-push-{}", opts.sync_options.sync_id, now_ns);
        let ckpts = Arc::new(InMemorySyncCheckpointStore::new());
        let engine = SyncEngine::new(
            Arc::clone(&self.local_meta),
            Arc::clone(&self.local_blob),
        )
        .with_checkpoint_store(ckpts)
        .with_audit_sink(Arc::clone(&self.audit));
        let remote_receipt = engine.sync_commit(
            final_commit,
            remote,
            remote_branch,
            push_opts,
            now_ns,
        )?;
        self.update_local_anchor(local_b.volume_id, final_commit, &anchor_label)?;

        Ok(BidirectionalSyncOutcome {
            state: div_state,
            published_commit: Some(final_commit),
            staged_session_id: None,
            conflicts_count: session.conflicts.len(),
            conflict_copies,
            local_receipt: None,
            remote_receipt: Some(remote_receipt),
            synced_anchors: true,
        })
    }

    fn materialize_conflict_copies(
        &self,
        branch_id: BranchId,
        epoch: BranchEpoch,
        copies: &[(String, Vec<u8>)],
        inline_threshold: usize,
        now_ns: u64,
    ) -> FsResult<()> {
        let mut ops = Vec::new();
        let mut checks = Vec::new();
        let mut staged_blobs = Vec::new();
        for (rel_path, data) in copies {
            let trimmed = rel_path.trim_start_matches('/');
            let parts: Vec<&str> = trimmed.split('/').filter(|s| !s.is_empty()).collect();
            if parts.is_empty() {
                continue;
            }
            let mut parent = ROOT_INODE_ID;
            for dir_seg in &parts[..parts.len() - 1] {
                if let Some(child) =
                    self.local_meta.lookup_dentry(branch_id, parent, dir_seg)?
                {
                    parent = child;
                } else {
                    let dir_ino = InodeId(self.local_meta.allocate_ids(1)?);
                    let dir_meta = InodeMeta::new_dir(dir_ino, Generation(1), 0o755, now_ns);
                    ops.push(MetaOp::PutInode(dir_meta));
                    ops.push(MetaOp::PutDentry {
                        parent,
                        name: (*dir_seg).to_string(),
                        target: dir_ino,
                    });
                    parent = dir_ino;
                }
            }
            let fname = parts[parts.len() - 1].to_string();
            let file_ino = InodeId(self.local_meta.allocate_ids(1)?);
            let mut meta = InodeMeta::new_file(file_ino, Generation(1), 0o644, now_ns);
            meta.size = data.len() as u64;
            if data.len() <= inline_threshold {
                meta.inline_data = Some(data.clone());
            } else {
                let bid = self.local_blob.allocate_blob_id();
                let loc = self
                    .local_blob
                    .write_blob(bid, data, ReserveClass::UserWrite)?;
                let digest = *blake3::hash(data).as_bytes();
                let rec = ObjectRecord {
                    blob_id: bid,
                    state: BlobState::Published,
                    location: loc,
                    size: data.len() as u64,
                    exclusive_workspace_id: None,
                    created_rev: 0,
                    storage_tier: Default::default(),
                    content_hash: Some(digest),
                    security_domain: None,
                };
                staged_blobs.push(rec);
                meta.extents.push(ExtentEntry {
                    logical_offset: 0,
                    blob_id: bid,
                    blob_offset: 0,
                    len: data.len() as u64,
                });
            }
            checks.push(ReadCheck::DentryAbsent(parent, fname.clone()));
            ops.push(MetaOp::PutInode(meta));
            ops.push(MetaOp::PutDentry {
                parent,
                name: fname,
                target: file_ino,
            });
        }
        if !staged_blobs.is_empty() {
            self.local_blob.sync_staged()?;
            for rec in staged_blobs {
                ops.push(MetaOp::RegisterObject(rec));
            }
        }
        if ops.is_empty() {
            return Ok(());
        }
        let op_id = OperationId(self.local_meta.allocate_ids(1)?);
        let digest = MutationPlan::compute_digest(branch_id, epoch, &checks, &ops);
        let plan = MutationPlan {
            op_id,
            payload_digest: digest,
            branch_id,
            expected_epoch: epoch,
            durability: DurabilityMode::Durable,
            checks,
            ops,
        };
        match self.local_meta.apply_plan(plan)? {
            fs_core::CommitOutcome::Committed { .. } => Ok(()),
            other => Err(FsError::Conflict(format!(
                "failed to write conflict copies: {:?}",
                other
            ))),
        }
    }
}
