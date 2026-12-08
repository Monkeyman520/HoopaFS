use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fs_core::{
    AuditAction, AuditEvent, AuditOutcome, BlobId, BranchId, ChangeSummary, CommitId,
    CommitTreeExport, ExtentEntry, FsError, FsResult, InodeId, InodeMeta, NodeKind, NoopAuditSink,
    SharedAuditSink, SharedBlobStore, SharedMetadataStore, SnapshotId, SyncAnchor, VolumeId,
};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};

use crate::checkpoint::{
    InMemorySyncCheckpointStore, SyncCheckpoint, SyncCheckpointStore, SyncPhase,
};
use crate::delta::{
    FastCdcConfig, RsyncDeltaConfig, RsyncRollingDelta, compute_fastcdc_delta_from_chunks,
    delta_ops_copied_bytes, delta_ops_literal_bytes,
};
use crate::diff::{MaterializedTree, materialize_commit_tree};
use crate::transport::{
    ApplyFastCdcDeltaRequest, ApplyRsyncDeltaRequest, PublishSyncRequest, StageBlobRequest,
    StageCommitRequest, SyncNegotiationRequest, SyncNegotiationResponse, SyncTransport,
    read_exported_inode_bytes,
};

/// Unidirectional sync strategy (`SYN-003`, `SYN-004`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum SyncMode {
    Full,
    Incremental,
    #[default]
    Auto,
}

/// Optional byte-level delta transfer codec (`SYN-008`, `SYN-012`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum DeltaMode {
    #[default]
    None,
    FastCdc,
    Rsync,
}

/// Options controlling a unidirectional sync operation (`SYN-003`–`SYN-008`, `SYN-012`).
#[derive(Clone)]
pub struct SyncOptions {
    pub sync_id: String,
    pub mode: SyncMode,
    pub delta_mode: DeltaMode,
    pub fastcdc_config: FastCdcConfig,
    pub rsync_config: RsyncDeltaConfig,
    pub max_bytes_per_sec: Option<u64>,
    pub max_concurrency: usize,
    pub anchor_label: Option<String>,
    pub resume: bool,
    pub audit: Option<SharedAuditSink>,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            sync_id: "default-sync".to_string(),
            mode: SyncMode::Auto,
            delta_mode: DeltaMode::None,
            fastcdc_config: FastCdcConfig::default(),
            rsync_config: RsyncDeltaConfig::default(),
            max_bytes_per_sec: None,
            max_concurrency: 4,
            anchor_label: None,
            resume: false,
            audit: None,
        }
    }
}

/// Summary receipt returned after a successful unidirectional sync (`SYN-003`–`SYN-008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncReceipt {
    pub sync_id: String,
    pub mode_used: SyncMode,
    pub delta_mode_used: DeltaMode,
    pub source_commit: CommitId,
    pub target_branch: BranchId,
    pub previous_target_head: CommitId,
    pub published_target_head: CommitId,
    pub target_epoch: fs_core::BranchEpoch,
    pub commits_staged: usize,
    pub blobs_transferred: usize,
    pub blobs_skipped: usize,
    pub delta_inodes_transferred: usize,
    pub bytes_transferred: u64,
    pub bytes_saved: u64,
    pub resumed_from_checkpoint: bool,
    pub peak_concurrency: usize,
    pub elapsed_ns: u64,
    pub anchor_label: String,
}

/// Unidirectional sync orchestrator executing `Negotiate -> Plan -> Transfer -> Verify -> Stage -> Publish`.
pub struct SyncEngine {
    source_meta: SharedMetadataStore,
    source_blob: SharedBlobStore,
    checkpoints: Arc<dyn SyncCheckpointStore>,
    audit: SharedAuditSink,
}

impl SyncEngine {
    pub fn new(source_meta: SharedMetadataStore, source_blob: SharedBlobStore) -> Self {
        Self {
            source_meta,
            source_blob,
            checkpoints: Arc::new(InMemorySyncCheckpointStore::new()),
            audit: Arc::new(NoopAuditSink),
        }
    }

    pub fn with_checkpoint_store(mut self, checkpoints: Arc<dyn SyncCheckpointStore>) -> Self {
        self.checkpoints = checkpoints;
        self
    }

    pub fn with_audit_sink(mut self, audit: SharedAuditSink) -> Self {
        self.audit = audit;
        self
    }

    /// Synchronizes the current `HEAD` of `source_branch` onto `target_branch` via `target`.
    pub fn sync_branch(
        &self,
        source_branch: BranchId,
        target: &dyn SyncTransport,
        target_branch: BranchId,
        options: SyncOptions,
        now_ns: u64,
    ) -> FsResult<SyncReceipt> {
        let br = self
            .source_meta
            .get_branch(source_branch)?
            .ok_or(FsError::NotFound)?;
        self.sync_commit_internal(br.head_commit, target, target_branch, options, now_ns)
    }

    /// Synchronizes a specific `SnapshotId` onto `target_branch` via `target` (`SYN-004`).
    pub fn sync_snapshot(
        &self,
        snapshot_id: SnapshotId,
        target: &dyn SyncTransport,
        target_branch: BranchId,
        options: SyncOptions,
        now_ns: u64,
    ) -> FsResult<SyncReceipt> {
        let snap = self
            .source_meta
            .get_snapshot(snapshot_id)?
            .ok_or(FsError::NotFound)?;
        self.sync_commit_internal(snap.commit_id, target, target_branch, options, now_ns)
    }

    /// Synchronizes an arbitrary `CommitId` onto `target_branch` via `target`.
    pub fn sync_commit(
        &self,
        source_commit: CommitId,
        target: &dyn SyncTransport,
        target_branch: BranchId,
        options: SyncOptions,
        now_ns: u64,
    ) -> FsResult<SyncReceipt> {
        self.sync_commit_internal(source_commit, target, target_branch, options, now_ns)
    }

    fn sync_commit_internal(
        &self,
        source_commit: CommitId,
        target: &dyn SyncTransport,
        target_branch: BranchId,
        options: SyncOptions,
        now_ns: u64,
    ) -> FsResult<SyncReceipt> {
        let start_instant = Instant::now();
        options.fastcdc_config.validate()?;
        options.rsync_config.validate()?;
        let max_concurrency = options.max_concurrency.max(1);
        let audit = options
            .audit
            .as_ref()
            .unwrap_or(&self.audit)
            .clone();

        let source_node = self
            .source_meta
            .get_commit(source_commit)?
            .ok_or(FsError::NotFound)?;
        let source_volume = source_node.volume_id;

        let anchor_label = options
            .anchor_label
            .clone()
            .unwrap_or_else(|| format!("sync:vol{}:br{}", source_volume.0, target_branch.0));

        let ancestors = collect_ancestors_bfs(self.source_meta.as_ref(), source_commit)?;

        // Phase 1: Negotiate
        let neg = match target.target_negotiate(SyncNegotiationRequest {
            target_branch,
            source_volume,
            source_head: source_commit,
            anchor_label: Some(anchor_label.clone()),
            known_source_commits: ancestors.clone(),
        }) {
            Ok(resp) => {
                record_audit(
                    &audit,
                    AuditAction::SyncNegotiate,
                    AuditOutcome::Success,
                    source_volume,
                    target_branch,
                    source_commit,
                    format!(
                        "negotiated sync '{}' target_head={:?} epoch={:?}",
                        options.sync_id, resp.target_head, resp.target_epoch
                    ),
                    now_ns,
                );
                resp
            }
            Err(e) => {
                record_audit(
                    &audit,
                    AuditAction::SyncNegotiate,
                    AuditOutcome::Failed,
                    source_volume,
                    target_branch,
                    source_commit,
                    format!("sync '{}' negotiate failed: {e}", options.sync_id),
                    now_ns,
                );
                return Err(e);
            }
        };

        // Load or initialize checkpoint (`SYN-006`)
        let (mut ckpt, resumed_from_checkpoint) = if options.resume {
            if let Some(mut existing) = self.checkpoints.load(&options.sync_id)? {
                if existing.source_commit != source_commit || existing.target_branch != target_branch {
                    let msg = format!(
                        "checkpoint '{}' mismatch (expected commit {:?}/branch {:?}, got {:?}/{:?})",
                        options.sync_id,
                        existing.source_commit,
                        existing.target_branch,
                        source_commit,
                        target_branch
                    );
                    record_audit(
                        &audit,
                        AuditAction::SyncAbort,
                        AuditOutcome::Denied,
                        source_volume,
                        target_branch,
                        source_commit,
                        msg.clone(),
                        now_ns,
                    );
                    return Err(FsError::InvalidArgument(msg));
                }
                if existing.expected_target_epoch != neg.target_epoch {
                    let staged = collect_checkpoint_target_blobs(&existing);
                    let _ = target.target_retire_staged_blobs(&staged);
                    existing.phase = SyncPhase::Aborted;
                    existing.updated_ns = now_ns;
                    let _ = self.checkpoints.save(&existing);
                    record_audit(
                        &audit,
                        AuditAction::SyncAbort,
                        AuditOutcome::Denied,
                        source_volume,
                        target_branch,
                        source_commit,
                        "target epoch changed since interrupted sync checkpoint (INV-015)",
                        now_ns,
                    );
                    return Err(FsError::StaleEpoch);
                }
                if existing.expected_target_head != neg.target_head {
                    let staged = collect_checkpoint_target_blobs(&existing);
                    let _ = target.target_retire_staged_blobs(&staged);
                    existing.phase = SyncPhase::Aborted;
                    existing.updated_ns = now_ns;
                    let _ = self.checkpoints.save(&existing);
                    let msg = format!(
                        "target head {:?} diverged from checkpoint expected {:?} (INV-015)",
                        neg.target_head, existing.expected_target_head
                    );
                    record_audit(
                        &audit,
                        AuditAction::SyncAbort,
                        AuditOutcome::Denied,
                        source_volume,
                        target_branch,
                        source_commit,
                        msg.clone(),
                        now_ns,
                    );
                    return Err(FsError::SyncDiverged(msg));
                }
                existing.phase = SyncPhase::Planning;
                existing.updated_ns = now_ns;
                (existing, true)
            } else {
                (
                    SyncCheckpoint::new(
                        options.sync_id.clone(),
                        source_volume,
                        source_commit,
                        neg.target_volume,
                        target_branch,
                        neg.target_head,
                        neg.target_epoch,
                        now_ns,
                    ),
                    false,
                )
            }
        } else {
            (
                SyncCheckpoint::new(
                    options.sync_id.clone(),
                    source_volume,
                    source_commit,
                    neg.target_volume,
                    target_branch,
                    neg.target_head,
                    neg.target_epoch,
                    now_ns,
                ),
                false,
            )
        };
        ckpt.phase = SyncPhase::Planning;
        self.checkpoints.save(&ckpt)?;

        // Phase 2: Plan
        let (source_base, target_base) =
            self.resolve_baseline(&ancestors, &anchor_label, source_volume, &neg, target)?;

        let (mode_used, effective_src_base, effective_tgt_base) = match options.mode {
            SyncMode::Full => (SyncMode::Full, None, None),
            SyncMode::Incremental => {
                if source_base.is_some() {
                    (SyncMode::Incremental, source_base, target_base)
                } else {
                    let msg = "incremental sync requested without shared SyncAnchor or common ancestor".to_string();
                    ckpt.phase = SyncPhase::Aborted;
                    self.checkpoints.save(&ckpt)?;
                    record_audit(
                        &audit,
                        AuditAction::SyncAbort,
                        AuditOutcome::Denied,
                        source_volume,
                        target_branch,
                        source_commit,
                        msg.clone(),
                        now_ns,
                    );
                    return Err(FsError::SyncDiverged(msg));
                }
            }
            SyncMode::Auto => {
                if source_base.is_some() {
                    (SyncMode::Incremental, source_base, target_base)
                } else {
                    (SyncMode::Full, None, None)
                }
            }
        };

        // Short-circuit if target is already at the exact anchored commit.
        if mode_used == SyncMode::Incremental
            && effective_src_base == Some(source_commit)
            && effective_tgt_base == Some(neg.target_head)
        {
            ckpt.phase = SyncPhase::Published;
            ckpt.updated_ns = now_ns;
            self.checkpoints.save(&ckpt)?;
            record_audit(
                &audit,
                AuditAction::SyncPublish,
                AuditOutcome::Success,
                source_volume,
                target_branch,
                source_commit,
                format!("sync '{}' already up to date", options.sync_id),
                now_ns,
            );
            return Ok(SyncReceipt {
                sync_id: options.sync_id,
                mode_used,
                delta_mode_used: options.delta_mode,
                source_commit,
                target_branch,
                previous_target_head: neg.target_head,
                published_target_head: neg.target_head,
                target_epoch: neg.target_epoch,
                commits_staged: 0,
                blobs_transferred: 0,
                blobs_skipped: 0,
                delta_inodes_transferred: 0,
                bytes_transferred: 0,
                bytes_saved: 0,
                resumed_from_checkpoint,
                peak_concurrency: 0,
                elapsed_ns: start_instant.elapsed().as_nanos() as u64,
                anchor_label,
            });
        }

        let commits_to_stage =
            self.build_commit_exports(mode_used, source_commit, effective_src_base)?;

        // Build path map for source_commit to support file-level FastCDC/Rsync deltas.
        let source_tree = materialize_commit_tree(self.source_meta.as_ref(), source_commit)?;
        let delta_basis_commit = effective_tgt_base.unwrap_or(neg.target_head);
        let target_basis_tree = if options.delta_mode != DeltaMode::None {
            match target.target_fetch_commit_tree(delta_basis_commit) {
                Ok(exp) => Some(materialize_exported_tree(&exp)),
                Err(_) => None,
            }
        } else {
            None
        };

        let mut delta_tasks = Vec::new();
        let mut delta_handled_inodes: HashSet<InodeId> =
            ckpt.completed_delta_inodes.iter().copied().collect();

        if options.delta_mode != DeltaMode::None {
            if let Some(ref tgt_tree) = target_basis_tree {
                let min_delta_bytes = match options.delta_mode {
                    DeltaMode::FastCdc => options.fastcdc_config.min_size,
                    DeltaMode::Rsync => options.rsync_config.block_size,
                    DeltaMode::None => usize::MAX,
                };
                // Deduplicate by InodeId (hardlinks share one inode).
                let mut seen_inodes = HashSet::new();
                for (path, src_node) in &source_tree.nodes {
                    if src_node.meta.kind != NodeKind::File
                        || src_node.meta.extents.is_empty()
                        || !seen_inodes.insert(src_node.meta.id)
                    {
                        continue;
                    }
                    if delta_handled_inodes.contains(&src_node.meta.id) {
                        continue;
                    }
                    let Some(tgt_node) = tgt_tree.nodes.get(path) else {
                        continue;
                    };
                    if tgt_node.meta.kind != NodeKind::File || tgt_node.meta.extents.is_empty() {
                        continue;
                    }
                    if src_node.meta.size < min_delta_bytes as u64
                        || tgt_node.meta.size < min_delta_bytes as u64
                    {
                        continue;
                    }
                    let src_bytes = read_exported_inode_bytes(
                        self.source_meta.as_ref(),
                        self.source_blob.as_ref(),
                        &src_node.meta,
                    )?;
                    let src_full_hash = *blake3::hash(&src_bytes).as_bytes();
                    let existing = target.target_check_blobs(&[src_full_hash])?;
                    if let Some(Some(existing_bid)) = existing.first() {
                        delta_handled_inodes.insert(src_node.meta.id);
                        ckpt.completed_delta_inodes.insert(src_node.meta.id);
                        ckpt.delta_reconstructed_extents.insert(
                            src_node.meta.id,
                            vec![ExtentEntry {
                                logical_offset: 0,
                                blob_id: *existing_bid,
                                blob_offset: 0,
                                len: src_bytes.len() as u64,
                            }],
                        );
                        ckpt.bytes_saved =
                            ckpt.bytes_saved.saturating_add(src_bytes.len() as u64);
                        continue;
                    }
                    delta_handled_inodes.insert(src_node.meta.id);
                    delta_tasks.push(DeltaTransferTask {
                        src_inode_id: src_node.meta.id,
                        src_bytes,
                        src_full_hash,
                        base_commit: delta_basis_commit,
                        base_inode_id: tgt_node.meta.id,
                    });
                }
            }
        }

        // Collect all unique BlobIds referenced by staged commits (excluding source_commit's
        // delta-handled inodes).
        let mut needed_blobs = BTreeSet::new();
        for exp in &commits_to_stage {
            let is_final = exp.node.id == source_commit;
            for inode in &exp.inodes {
                if is_final && delta_handled_inodes.contains(&inode.id) {
                    continue;
                }
                for ext in &inode.extents {
                    needed_blobs.insert(ext.blob_id);
                }
            }
        }

        let mut run_blobs_skipped = 0usize;
        let mut run_bytes_saved = 0u64;
        let mut missing_check_list: Vec<(BlobId, [u8; 32], Vec<u8>)> = Vec::new();

        for src_bid in needed_blobs {
            if ckpt.transferred_blobs.contains(&src_bid)
                && ckpt.staged_blob_map.contains_key(&src_bid)
            {
                run_blobs_skipped += 1;
                continue;
            }
            let obj = self
                .source_meta
                .get_object(src_bid)?
                .ok_or_else(|| FsError::CorruptionDetected(format!("missing source blob {src_bid:?}")))?;
            let data = self.source_blob.read_blob(&obj.location)?;
            let hash = *blake3::hash(&data).as_bytes();
            missing_check_list.push((src_bid, hash, data.to_vec()));
        }

        let mut blob_tasks = Vec::new();
        if !missing_check_list.is_empty() {
            let hashes: Vec<[u8; 32]> = missing_check_list.iter().map(|(_, h, _)| *h).collect();
            let existing = target.target_check_blobs(&hashes)?;
            for ((src_bid, hash, bytes), found) in missing_check_list.into_iter().zip(existing) {
                if let Some(target_bid) = found {
                    ckpt.transferred_blobs.insert(src_bid);
                    ckpt.staged_blob_map.insert(src_bid, target_bid);
                    run_blobs_skipped += 1;
                    run_bytes_saved = run_bytes_saved.saturating_add(bytes.len() as u64);
                } else {
                    blob_tasks.push(BlobTransferTask {
                        src_blob_id: src_bid,
                        content_hash: hash,
                        bytes,
                    });
                }
            }
        }

        // Phase 3 & 4: Transfer & Verify (rate-limited + bounded concurrency + checkpoints)
        ckpt.phase = SyncPhase::Transferring;
        ckpt.updated_ns = now_ns;
        self.checkpoints.save(&ckpt)?;

        let rate_limiter = options.max_bytes_per_sec.map(TokenBucket::new);
        let stats = TransferRunStats::default();
        let ckpt_mutex = Mutex::new(ckpt);

        let transfer_res = self.execute_transfers(
            target,
            &options,
            max_concurrency,
            rate_limiter.as_ref(),
            delta_tasks,
            blob_tasks,
            &ckpt_mutex,
            &stats,
            now_ns,
        );

        let mut ckpt = ckpt_mutex.into_inner();
        if let Err(e) = transfer_res {
            ckpt.phase = SyncPhase::Aborted;
            ckpt.updated_ns = now_ns;
            let _ = self.checkpoints.save(&ckpt);
            record_audit(
                &audit,
                AuditAction::SyncAbort,
                AuditOutcome::Failed,
                source_volume,
                target_branch,
                source_commit,
                format!("sync '{}' aborted during transfer: {e}", options.sync_id),
                now_ns,
            );
            return Err(e);
        }

        // Phase 5: Stage commits on target (without advancing target HEAD)
        ckpt.phase = SyncPhase::Staging;
        ckpt.updated_ns = now_ns;
        self.checkpoints.save(&ckpt)?;

        let mut commits_staged = 0usize;
        for exp in commits_to_stage {
            if ckpt.staged_commits.contains_key(&exp.node.id) {
                continue;
            }
            let delta_extents = if exp.node.id == source_commit {
                ckpt.delta_reconstructed_extents.clone()
            } else {
                BTreeMap::new()
            };
            let staged_cid = match target.target_stage_commit(StageCommitRequest {
                target_branch,
                export: exp.clone(),
                staged_blob_map: ckpt.staged_blob_map.clone(),
                delta_reconstructed_extents: delta_extents,
                commit_id_map: ckpt.staged_commits.clone(),
            }) {
                Ok(cid) => cid,
                Err(e) => {
                    ckpt.phase = SyncPhase::Aborted;
                    ckpt.updated_ns = now_ns;
                    let _ = self.checkpoints.save(&ckpt);
                    record_audit(
                        &audit,
                        AuditAction::SyncAbort,
                        AuditOutcome::Failed,
                        source_volume,
                        target_branch,
                        source_commit,
                        format!("sync '{}' failed staging commit {:?}: {e}", options.sync_id, exp.node.id),
                        now_ns,
                    );
                    return Err(e);
                }
            };
            ckpt.staged_commits.insert(exp.node.id, staged_cid);
            commits_staged += 1;
            ckpt.updated_ns = now_ns;
            self.checkpoints.save(&ckpt)?;
        }

        let new_head_commit = *ckpt.staged_commits.get(&source_commit).ok_or_else(|| {
            FsError::CorruptionDetected("staged source_commit missing from checkpoint".into())
        })?;

        let all_staged_target_blobs = collect_checkpoint_target_blobs(&ckpt);

        let summary = compute_sync_summary(target_basis_tree.as_ref(), &source_tree);

        // Phase 6: Publish atomically with `(target_head, target_epoch)` guard (`INV-015`)
        let pub_resp = match target.target_publish(PublishSyncRequest {
            sync_id: options.sync_id.clone(),
            target_branch,
            expected_target_head: neg.target_head,
            expected_target_epoch: neg.target_epoch,
            new_head_commit,
            staged_blob_ids: all_staged_target_blobs.clone(),
            anchor_label: Some(anchor_label.clone()),
            summary,
            now_ns,
        }) {
            Ok(resp) => resp,
            Err(e) => {
                let outcome = if matches!(e, FsError::SyncDiverged(_) | FsError::StaleEpoch) {
                    let _ = target.target_retire_staged_blobs(&all_staged_target_blobs);
                    ckpt.phase = SyncPhase::Aborted;
                    AuditOutcome::Denied
                } else {
                    AuditOutcome::Failed
                };
                ckpt.updated_ns = now_ns;
                let _ = self.checkpoints.save(&ckpt);
                record_audit(
                    &audit,
                    AuditAction::SyncAbort,
                    outcome,
                    source_volume,
                    target_branch,
                    source_commit,
                    format!("sync '{}' publish rejected: {e}", options.sync_id),
                    now_ns,
                );
                return Err(e);
            }
        };

        // Advance/register matching SyncAnchor on source volume (`SYN-002`)
        let existing_src_anchor = self
            .source_meta
            .list_sync_anchors(source_volume)?
            .into_iter()
            .find(|a| a.label == anchor_label);
        let src_anchor_id = match existing_src_anchor {
            Some(a) => a.anchor_id,
            None => self.source_meta.allocate_ids(1)?,
        };
        self.source_meta.register_sync_anchor(SyncAnchor {
            anchor_id: src_anchor_id,
            volume_id: source_volume,
            commit_id: source_commit,
            label: anchor_label.clone(),
        })?;

        ckpt.phase = SyncPhase::Published;
        ckpt.updated_ns = now_ns;
        self.checkpoints.save(&ckpt)?;

        record_audit(
            &audit,
            AuditAction::SyncPublish,
            AuditOutcome::Success,
            source_volume,
            target_branch,
            source_commit,
            format!(
                "sync '{}' published {:?} -> target {:?} (blobs={}, skipped={}, delta_inodes={})",
                options.sync_id,
                source_commit,
                pub_resp.published_commit,
                stats.blobs_transferred.load(Ordering::Relaxed),
                run_blobs_skipped,
                stats.delta_inodes.load(Ordering::Relaxed)
            ),
            now_ns,
        );

        let total_bytes_transferred = stats.bytes_transferred.load(Ordering::Relaxed);
        let total_bytes_saved = run_bytes_saved + stats.bytes_saved.load(Ordering::Relaxed);

        Ok(SyncReceipt {
            sync_id: options.sync_id,
            mode_used,
            delta_mode_used: options.delta_mode,
            source_commit,
            target_branch,
            previous_target_head: neg.target_head,
            published_target_head: pub_resp.published_commit,
            target_epoch: pub_resp.branch.epoch,
            commits_staged,
            blobs_transferred: stats.blobs_transferred.load(Ordering::Relaxed),
            blobs_skipped: run_blobs_skipped,
            delta_inodes_transferred: stats.delta_inodes.load(Ordering::Relaxed),
            bytes_transferred: total_bytes_transferred,
            bytes_saved: total_bytes_saved,
            resumed_from_checkpoint,
            peak_concurrency: stats.peak_concurrency.load(Ordering::Relaxed),
            elapsed_ns: start_instant.elapsed().as_nanos() as u64,
            anchor_label,
        })
    }

    fn resolve_baseline(
        &self,
        ancestors: &[CommitId],
        anchor_label: &str,
        source_volume: VolumeId,
        neg: &SyncNegotiationResponse,
        target: &dyn SyncTransport,
    ) -> FsResult<(Option<CommitId>, Option<CommitId>)> {
        let ancestor_set: HashSet<CommitId> = ancestors.iter().copied().collect();
        let src_anchors = self.source_meta.list_sync_anchors(source_volume)?;
        if let (Some(src_anc), Some(tgt_anc)) = (
            src_anchors.iter().find(|a| a.label == anchor_label),
            neg.shared_anchor.as_ref(),
        ) {
            if ancestor_set.contains(&src_anc.commit_id) {
                return Ok((Some(src_anc.commit_id), Some(tgt_anc.commit_id)));
            }
        }

        // Fall back to verified common ancestor commit ID present on both source and target.
        for &cid in ancestors {
            if neg.known_commits.contains(&cid) {
                if let (Some(src_node), Ok(tgt_exp)) = (
                    self.source_meta.get_commit(cid)?,
                    target.target_fetch_commit_tree(cid),
                ) {
                    if src_node.lineage_id == tgt_exp.node.lineage_id
                        && src_node.created_ns == tgt_exp.node.created_ns
                    {
                        return Ok((Some(cid), Some(cid)));
                    }
                }
            }
        }

        Ok((None, None))
    }

    fn build_commit_exports(
        &self,
        mode: SyncMode,
        source_commit: CommitId,
        source_base: Option<CommitId>,
    ) -> FsResult<Vec<CommitTreeExport>> {
        if mode == SyncMode::Full {
            let mut exp = self.source_meta.export_commit_tree(source_commit)?;
            exp.node.parents.clear();
            return Ok(vec![exp]);
        }

        let stop_at = source_base;
        let mut to_visit = VecDeque::new();
        let mut seen = HashSet::new();
        let mut collected = Vec::new();
        to_visit.push_back(source_commit);
        seen.insert(source_commit);

        while let Some(cid) = to_visit.pop_front() {
            if stop_at == Some(cid) {
                continue;
            }
            let exp = self.source_meta.export_commit_tree(cid)?;
            for &p in &exp.node.parents {
                if stop_at != Some(p) && seen.insert(p) {
                    to_visit.push_back(p);
                }
            }
            collected.push(exp);
        }

        // Topological post-order DFS: parents before children, ending with `source_commit`.
        let by_id: HashMap<CommitId, CommitTreeExport> =
            collected.into_iter().map(|e| (e.node.id, e)).collect();
        let mut visited = HashSet::new();
        let mut ordered = Vec::with_capacity(by_id.len());
        fn dfs_order(
            cid: CommitId,
            by_id: &HashMap<CommitId, CommitTreeExport>,
            visited: &mut HashSet<CommitId>,
            ordered: &mut Vec<CommitTreeExport>,
        ) {
            if !visited.insert(cid) {
                return;
            }
            if let Some(exp) = by_id.get(&cid) {
                for &p in &exp.node.parents {
                    dfs_order(p, by_id, visited, ordered);
                }
                ordered.push(exp.clone());
            }
        }
        dfs_order(source_commit, &by_id, &mut visited, &mut ordered);
        Ok(ordered)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_transfers(
        &self,
        target: &dyn SyncTransport,
        options: &SyncOptions,
        max_concurrency: usize,
        rate_limiter: Option<&TokenBucket>,
        delta_tasks: Vec<DeltaTransferTask>,
        blob_tasks: Vec<BlobTransferTask>,
        ckpt_mutex: &Mutex<SyncCheckpoint>,
        stats: &TransferRunStats,
        now_ns: u64,
    ) -> FsResult<()> {
        let mut work_items: Vec<WorkItem> = Vec::with_capacity(delta_tasks.len() + blob_tasks.len());
        for d in delta_tasks {
            work_items.push(WorkItem::Delta(d));
        }
        for b in blob_tasks {
            work_items.push(WorkItem::Blob(b));
        }
        if work_items.is_empty() {
            return Ok(());
        }

        let work_queue = Mutex::new(VecDeque::from(work_items));
        let abort_flag = AtomicBool::new(false);
        let first_err: Mutex<Option<FsError>> = Mutex::new(None);
        let semaphore = ConcurrencySemaphore::new(max_concurrency);
        let worker_count = max_concurrency.min(work_queue.lock().len());

        std::thread::scope(|scope| {
            for _ in 0..worker_count {
                scope.spawn(|| loop {
                    if abort_flag.load(Ordering::SeqCst) {
                        break;
                    }
                    let item = {
                        let mut q = work_queue.lock();
                        q.pop_front()
                    };
                    let Some(item) = item else {
                        break;
                    };

                    let _permit = semaphore.acquire(stats);
                    if abort_flag.load(Ordering::SeqCst) {
                        break;
                    }

                    let res = match item {
                        WorkItem::Delta(task) => self.run_delta_task(
                            target,
                            options,
                            rate_limiter,
                            task,
                            ckpt_mutex,
                            stats,
                            now_ns,
                        ),
                        WorkItem::Blob(task) => self.run_blob_task(
                            target,
                            rate_limiter,
                            task,
                            ckpt_mutex,
                            stats,
                            now_ns,
                        ),
                    };

                    if let Err(e) = res {
                        abort_flag.store(true, Ordering::SeqCst);
                        let mut err_guard = first_err.lock();
                        if err_guard.is_none() {
                            *err_guard = Some(e);
                        }
                        break;
                    }
                });
            }
        });

        if let Some(e) = first_err.into_inner() {
            return Err(e);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn run_delta_task(
        &self,
        target: &dyn SyncTransport,
        options: &SyncOptions,
        rate_limiter: Option<&TokenBucket>,
        task: DeltaTransferTask,
        ckpt_mutex: &Mutex<SyncCheckpoint>,
        stats: &TransferRunStats,
        now_ns: u64,
    ) -> FsResult<()> {
        let total_len = task.src_bytes.len() as u64;
        let (target_bid, wire_bytes, saved_bytes, used_delta) = match options.delta_mode {
            DeltaMode::FastCdc => {
                let base_chunks = target.target_fastcdc_chunks(
                    task.base_commit,
                    task.base_inode_id,
                    &options.fastcdc_config,
                )?;
                let delta = compute_fastcdc_delta_from_chunks(
                    &base_chunks,
                    &task.src_bytes,
                    &options.fastcdc_config,
                )?;
                let wire = delta.wire_payload_bytes();
                let reused = delta.reused_bytes;
                if wire < total_len {
                    if let Some(rl) = rate_limiter {
                        rl.acquire(wire);
                    }
                    let bid = target.target_apply_fastcdc_delta(ApplyFastCdcDeltaRequest {
                        source_inode_id: task.src_inode_id,
                        base_commit: task.base_commit,
                        base_inode_id: task.base_inode_id,
                        delta,
                        expected_full_hash: task.src_full_hash,
                    })?;
                    (bid, wire, reused, true)
                } else {
                    if let Some(rl) = rate_limiter {
                        rl.acquire(total_len);
                    }
                    let bid = target.target_stage_blob(StageBlobRequest {
                        source_blob_id: BlobId(0),
                        content_hash: task.src_full_hash,
                        data: task.src_bytes,
                    })?;
                    (bid, total_len, 0, false)
                }
            }
            DeltaMode::Rsync => {
                let sigs = target.target_rsync_signatures(
                    task.base_commit,
                    task.base_inode_id,
                    &options.rsync_config,
                )?;
                let ops = RsyncRollingDelta::compute_delta(
                    &sigs,
                    &task.src_bytes,
                    &options.rsync_config,
                )?;
                let wire = delta_ops_literal_bytes(&ops);
                let copied = delta_ops_copied_bytes(&ops);
                if wire < total_len {
                    if let Some(rl) = rate_limiter {
                        rl.acquire(wire);
                    }
                    let bid = target.target_apply_rsync_delta(ApplyRsyncDeltaRequest {
                        source_inode_id: task.src_inode_id,
                        base_commit: task.base_commit,
                        base_inode_id: task.base_inode_id,
                        ops,
                        max_frame_bytes: options.rsync_config.max_frame_bytes,
                        expected_full_hash: task.src_full_hash,
                    })?;
                    (bid, wire, copied, true)
                } else {
                    if let Some(rl) = rate_limiter {
                        rl.acquire(total_len);
                    }
                    let bid = target.target_stage_blob(StageBlobRequest {
                        source_blob_id: BlobId(0),
                        content_hash: task.src_full_hash,
                        data: task.src_bytes,
                    })?;
                    (bid, total_len, 0, false)
                }
            }
            DeltaMode::None => unreachable!("delta task only created when delta_mode != None"),
        };

        stats.bytes_transferred.fetch_add(wire_bytes, Ordering::Relaxed);
        stats.bytes_saved.fetch_add(saved_bytes, Ordering::Relaxed);
        if used_delta {
            stats.delta_inodes.fetch_add(1, Ordering::Relaxed);
        } else {
            stats.blobs_transferred.fetch_add(1, Ordering::Relaxed);
        }

        let mut ckpt = ckpt_mutex.lock();
        ckpt.completed_delta_inodes.insert(task.src_inode_id);
        ckpt.delta_reconstructed_extents.insert(
            task.src_inode_id,
            vec![ExtentEntry {
                logical_offset: 0,
                blob_id: target_bid,
                blob_offset: 0,
                len: total_len,
            }],
        );
        ckpt.bytes_transferred = ckpt.bytes_transferred.saturating_add(wire_bytes);
        ckpt.bytes_saved = ckpt.bytes_saved.saturating_add(saved_bytes);
        ckpt.updated_ns = now_ns;
        self.checkpoints.save(&ckpt)?;
        Ok(())
    }

    fn run_blob_task(
        &self,
        target: &dyn SyncTransport,
        rate_limiter: Option<&TokenBucket>,
        task: BlobTransferTask,
        ckpt_mutex: &Mutex<SyncCheckpoint>,
        stats: &TransferRunStats,
        now_ns: u64,
    ) -> FsResult<()> {
        let len = task.bytes.len() as u64;
        if let Some(rl) = rate_limiter {
            rl.acquire(len);
        }
        let target_bid = target.target_stage_blob(StageBlobRequest {
            source_blob_id: task.src_blob_id,
            content_hash: task.content_hash,
            data: task.bytes,
        })?;

        stats.blobs_transferred.fetch_add(1, Ordering::Relaxed);
        stats.bytes_transferred.fetch_add(len, Ordering::Relaxed);

        let mut ckpt = ckpt_mutex.lock();
        ckpt.transferred_blobs.insert(task.src_blob_id);
        ckpt.staged_blob_map.insert(task.src_blob_id, target_bid);
        ckpt.bytes_transferred = ckpt.bytes_transferred.saturating_add(len);
        ckpt.updated_ns = now_ns;
        self.checkpoints.save(&ckpt)?;
        Ok(())
    }
}

struct DeltaTransferTask {
    src_inode_id: InodeId,
    src_bytes: Vec<u8>,
    src_full_hash: [u8; 32],
    base_commit: CommitId,
    base_inode_id: InodeId,
}

struct BlobTransferTask {
    src_blob_id: BlobId,
    content_hash: [u8; 32],
    bytes: Vec<u8>,
}

enum WorkItem {
    Delta(DeltaTransferTask),
    Blob(BlobTransferTask),
}

#[derive(Default)]
struct TransferRunStats {
    blobs_transferred: AtomicUsize,
    delta_inodes: AtomicUsize,
    bytes_transferred: AtomicU64,
    bytes_saved: AtomicU64,
    active_concurrency: AtomicUsize,
    peak_concurrency: AtomicUsize,
}

struct ConcurrencySemaphore {
    state: Mutex<usize>,
    cvar: Condvar,
}

impl ConcurrencySemaphore {
    fn new(max_permits: usize) -> Self {
        Self {
            state: Mutex::new(max_permits.max(1)),
            cvar: Condvar::new(),
        }
    }

    fn acquire<'a>(&'a self, stats: &'a TransferRunStats) -> SemaphorePermit<'a> {
        let mut avail = self.state.lock();
        while *avail == 0 {
            self.cvar.wait(&mut avail);
        }
        *avail -= 1;
        let cur = stats.active_concurrency.fetch_add(1, Ordering::SeqCst) + 1;
        stats.peak_concurrency.fetch_max(cur, Ordering::SeqCst);
        SemaphorePermit { sem: self, stats }
    }
}

struct SemaphorePermit<'a> {
    sem: &'a ConcurrencySemaphore,
    stats: &'a TransferRunStats,
}

impl Drop for SemaphorePermit<'_> {
    fn drop(&mut self) {
        self.stats.active_concurrency.fetch_sub(1, Ordering::SeqCst);
        let mut avail = self.sem.state.lock();
        *avail += 1;
        self.sem.cvar.notify_one();
    }
}

/// Token-bucket bandwidth pacer (`SYN-007`).
struct TokenBucket {
    rate_bps: u64,
    capacity: f64,
    state: Mutex<TokenState>,
}

struct TokenState {
    tokens: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(rate_bps: u64) -> Self {
        let rate = rate_bps.max(1);
        let capacity = ((rate / 10).clamp(1, 64 * 1024)).min(rate) as f64;
        Self {
            rate_bps: rate,
            capacity,
            state: Mutex::new(TokenState {
                tokens: 0.0,
                last_refill: Instant::now(),
            }),
        }
    }

    fn acquire(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut remaining = bytes;
        let step_max = (self.capacity.floor() as u64).max(1);

        while remaining > 0 {
            let chunk = remaining.min(step_max);
            let sleep_dur = {
                let mut g = self.state.lock();
                let now = Instant::now();
                let elapsed = now.duration_since(g.last_refill).as_secs_f64();
                g.tokens = (g.tokens + elapsed * self.rate_bps as f64).min(self.capacity);
                g.last_refill = now;

                if g.tokens >= chunk as f64 {
                    g.tokens -= chunk as f64;
                    remaining -= chunk;
                    None
                } else {
                    let deficit = (chunk as f64) - g.tokens;
                    Some(Duration::from_secs_f64(deficit / self.rate_bps as f64))
                }
            };
            if let Some(d) = sleep_dur {
                std::thread::sleep(d.max(Duration::from_micros(200)));
            }
        }
    }
}

fn collect_ancestors_bfs(
    meta: &dyn fs_core::MetadataStore,
    start: CommitId,
) -> FsResult<Vec<CommitId>> {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    let mut order = Vec::new();
    visited.insert(start);
    queue.push_back(start);
    while let Some(cid) = queue.pop_front() {
        order.push(cid);
        if let Some(node) = meta.get_commit(cid)? {
            for &p in &node.parents {
                if visited.insert(p) {
                    queue.push_back(p);
                }
            }
        }
    }
    Ok(order)
}

fn materialize_exported_tree(export: &CommitTreeExport) -> MaterializedTree {
    let inode_map: HashMap<u64, InodeMeta> =
        export.inodes.iter().map(|m| (m.id.0, m.clone())).collect();
    let root = inode_map
        .get(&fs_core::ROOT_INODE_ID.0)
        .cloned()
        .unwrap_or_else(|| InodeMeta::new_dir(fs_core::ROOT_INODE_ID, fs_core::Generation(1), 0o755, 0));

    let mut children: BTreeMap<u64, BTreeMap<String, u64>> = BTreeMap::new();
    for d in &export.dentries {
        children
            .entry(d.parent.0)
            .or_default()
            .insert(d.name.clone(), d.target.0);
    }

    let mut raw_nodes = BTreeMap::new();
    let mut visited_dirs = BTreeSet::new();
    walk_export_recursive(
        fs_core::ROOT_INODE_ID.0,
        "",
        &inode_map,
        &children,
        &mut visited_dirs,
        &mut raw_nodes,
    );

    let mut nodes = BTreeMap::new();
    for (path, meta) in raw_nodes {
        nodes.insert(
            path.clone(),
            crate::diff::MaterializedNode {
                path,
                meta,
                hardlink_peers: Vec::new(),
            },
        );
    }
    MaterializedTree { root, nodes }
}

fn walk_export_recursive(
    dir_ino: u64,
    prefix: &str,
    inode_map: &HashMap<u64, InodeMeta>,
    children: &BTreeMap<u64, BTreeMap<String, u64>>,
    visited_dirs: &mut BTreeSet<u64>,
    out: &mut BTreeMap<String, InodeMeta>,
) {
    if !visited_dirs.insert(dir_ino) {
        return;
    }
    let Some(entries) = children.get(&dir_ino) else {
        return;
    };
    for (name, &target_ino) in entries {
        let Some(meta) = inode_map.get(&target_ino) else {
            continue;
        };
        if meta.overlay_whiteout {
            continue;
        }
        let full_path = if prefix.is_empty() {
            format!("/{name}")
        } else {
            format!("{prefix}/{name}")
        };
        let is_dir = meta.kind == NodeKind::Dir;
        out.insert(full_path.clone(), meta.clone());
        if is_dir {
            walk_export_recursive(
                target_ino,
                &full_path,
                inode_map,
                children,
                visited_dirs,
                out,
            );
        }
    }
}

fn compute_sync_summary(
    base_tree: Option<&MaterializedTree>,
    target_tree: &MaterializedTree,
) -> ChangeSummary {
    let mut summary = ChangeSummary::default();
    let Some(base) = base_tree else {
        summary.created = target_tree.nodes.len() as u64;
        summary.touched_paths = target_tree.nodes.keys().cloned().collect();
        return summary;
    };
    for (path, tn) in &target_tree.nodes {
        match base.nodes.get(path) {
            None => {
                summary.created += 1;
                summary.touched_paths.push(path.clone());
            }
            Some(bn) if bn.meta != tn.meta => {
                summary.modified += 1;
                summary.touched_paths.push(path.clone());
            }
            _ => {}
        }
    }
    for path in base.nodes.keys() {
        if !target_tree.nodes.contains_key(path) {
            summary.removed += 1;
            summary.touched_paths.push(path.clone());
        }
    }
    summary
}

#[allow(clippy::too_many_arguments)]
fn record_audit(
    audit: &SharedAuditSink,
    action: AuditAction,
    outcome: AuditOutcome,
    volume_id: VolumeId,
    branch_id: BranchId,
    commit_id: CommitId,
    detail: impl Into<String>,
    now_ns: u64,
) {
    let mut ev = AuditEvent::new(action, outcome, "sync-engine", detail, now_ns);
    ev.volume_id = Some(volume_id);
    ev.branch_id = Some(branch_id);
    ev.commit_id = Some(commit_id);
    let _ = audit.record(ev);
}

fn collect_checkpoint_target_blobs(ckpt: &SyncCheckpoint) -> Vec<BlobId> {
    let mut blobs: Vec<BlobId> = ckpt.staged_blob_map.values().copied().collect();
    for exts in ckpt.delta_reconstructed_extents.values() {
        for ext in exts {
            blobs.push(ext.blob_id);
        }
    }
    blobs.sort_by_key(|b| b.0);
    blobs.dedup();
    blobs
}
