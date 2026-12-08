use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use fs_core::{
    BlobId, BlobState, BlobStore, BranchEpoch, BranchId, BranchMeta, ChangeSummary, CommitId,
    CommitTreeExport, ExtentEntry, FsError, FsResult, InodeId, InodeMeta, MetadataStore, NodeKind,
    ObjectRecord, ReserveClass, SharedBlobStore, SharedMetadataStore, SyncAnchor, VolumeId,
};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};

use crate::delta::{
    DeltaOp, FastCdcChunk, FastCdcChunker, FastCdcConfig, FastCdcDelta, RsyncBlockSignature,
    RsyncDeltaConfig, RsyncRollingDelta, apply_delta_ops, apply_fastcdc_delta,
    delta_ops_literal_bytes,
};

/// Pair of BLAKE3 content hash and existing target `BlobId` returned by negotiation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExistingBlobEntry {
    pub content_hash: [u8; 32],
    pub blob_id: BlobId,
}

/// Request sent by `SyncEngine` during the `Negotiate` phase (`SYN-003`–`SYN-005`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncNegotiationRequest {
    pub target_branch: BranchId,
    pub source_volume: VolumeId,
    pub source_head: CommitId,
    pub anchor_label: Option<String>,
    pub known_source_commits: Vec<CommitId>,
}

/// Target state returned during the `Negotiate` phase (`INV-015`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncNegotiationResponse {
    pub target_volume: VolumeId,
    pub target_branch: BranchId,
    pub target_head: CommitId,
    pub target_epoch: BranchEpoch,
    pub shared_anchor: Option<SyncAnchor>,
    pub target_anchors: Vec<SyncAnchor>,
    pub known_commits: BTreeSet<CommitId>,
    pub existing_blobs: Vec<ExistingBlobEntry>,
}

/// Request to upload and stage a single missing blob on the target (`SYN-005`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageBlobRequest {
    pub source_blob_id: BlobId,
    pub content_hash: [u8; 32],
    pub data: Vec<u8>,
}

/// Request to reconstruct and stage a file blob on the target using a FastCDC delta (`SYN-012`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyFastCdcDeltaRequest {
    pub source_inode_id: InodeId,
    pub base_commit: CommitId,
    pub base_inode_id: InodeId,
    pub delta: FastCdcDelta,
    pub expected_full_hash: [u8; 32],
}

/// Request to reconstruct and stage a file blob on the target using rsync rolling-checksum ops (`SYN-008`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyRsyncDeltaRequest {
    pub source_inode_id: InodeId,
    pub base_commit: CommitId,
    pub base_inode_id: InodeId,
    pub ops: Vec<DeltaOp>,
    pub max_frame_bytes: usize,
    pub expected_full_hash: [u8; 32],
}

/// Request to stage a `CommitTreeExport` on the target without advancing `HEAD` (`INV-015`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageCommitRequest {
    pub target_branch: BranchId,
    pub export: CommitTreeExport,
    pub staged_blob_map: BTreeMap<BlobId, BlobId>,
    pub delta_reconstructed_extents: BTreeMap<InodeId, Vec<ExtentEntry>>,
    pub commit_id_map: BTreeMap<CommitId, CommitId>,
}

/// Consolidated stage payload descriptor for transport/wire batching (`T0008`-compatible).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncStagePayload {
    pub target_branch: BranchId,
    pub source_commit: CommitId,
    pub expected_target_head: CommitId,
    pub expected_target_epoch: BranchEpoch,
    pub commits: Vec<CommitTreeExport>,
    pub staged_blobs: Vec<BlobId>,
    pub new_sync_anchor: Option<String>,
}

/// Atomic publish request verifying `(expected_target_head, expected_target_epoch)` (`INV-015`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishSyncRequest {
    pub sync_id: String,
    pub target_branch: BranchId,
    pub expected_target_head: CommitId,
    pub expected_target_epoch: BranchEpoch,
    pub new_head_commit: CommitId,
    pub staged_blob_ids: Vec<BlobId>,
    pub anchor_label: Option<String>,
    pub summary: ChangeSummary,
    pub now_ns: u64,
}

/// Response returned after atomic target branch head advancement and anchor update (`SYN-002`, `INV-015`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncPublishResponse {
    pub branch: BranchMeta,
    pub published_commit: CommitId,
    pub anchor: Option<SyncAnchor>,
}

/// Transport-agnostic remote target endpoint seam implemented by local pools and HTTP clients (`T0008`).
pub trait SyncTransport: Send + Sync {
    fn target_negotiate(&self, req: SyncNegotiationRequest) -> FsResult<SyncNegotiationResponse>;

    fn target_check_blobs(&self, content_hashes: &[[u8; 32]]) -> FsResult<Vec<Option<BlobId>>>;

    fn target_stage_blob(&self, req: StageBlobRequest) -> FsResult<BlobId>;

    fn target_fetch_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport>;

    fn target_fastcdc_chunks(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &FastCdcConfig,
    ) -> FsResult<Vec<FastCdcChunk>>;

    fn target_apply_fastcdc_delta(&self, req: ApplyFastCdcDeltaRequest) -> FsResult<BlobId>;

    fn target_rsync_signatures(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<RsyncBlockSignature>>;

    fn target_apply_rsync_delta(&self, req: ApplyRsyncDeltaRequest) -> FsResult<BlobId>;

    fn target_stage_commit(&self, req: StageCommitRequest) -> FsResult<CommitId>;

    fn target_publish(&self, req: PublishSyncRequest) -> FsResult<SyncPublishResponse>;

    fn target_retire_staged_blobs(&self, blob_ids: &[BlobId]) -> FsResult<()> {
        let _ = blob_ids;
        Ok(())
    }

    fn fetch_branch_meta(&self, branch: BranchId) -> FsResult<BranchMeta> {
        let _ = branch;
        Err(FsError::NotSupported)
    }

    fn fetch_blob(&self, blob_id: BlobId) -> FsResult<Bytes> {
        let _ = blob_id;
        Err(FsError::NotSupported)
    }
}

/// In-process Pool-to-Pool [`SyncTransport`] wrapping a target `(SharedMetadataStore, SharedBlobStore)`.
pub struct LocalPoolSyncTransport {
    meta: SharedMetadataStore,
    blob: SharedBlobStore,
    hash_index: RwLock<HashMap<[u8; 32], BlobId>>,
    index_initialized: Mutex<bool>,
}

impl LocalPoolSyncTransport {
    pub fn new(meta: SharedMetadataStore, blob: SharedBlobStore) -> Self {
        Self {
            meta,
            blob,
            hash_index: RwLock::new(HashMap::new()),
            index_initialized: Mutex::new(false),
        }
    }

    pub fn target_meta(&self) -> &SharedMetadataStore {
        &self.meta
    }

    pub fn target_blob(&self) -> &SharedBlobStore {
        &self.blob
    }

    fn ensure_hash_index(&self) -> FsResult<()> {
        let mut init = self.index_initialized.lock();
        if *init {
            return Ok(());
        }
        let objects = self.meta.list_objects()?;
        let mut idx = self.hash_index.write();
        for obj in objects {
            if !matches!(obj.state, BlobState::Published | BlobState::Staged) {
                continue;
            }
            if let Ok(data) = self.blob.read_blob(&obj.location) {
                let hash = *blake3::hash(&data).as_bytes();
                // Prefer Published blobs if multiple objects share a content digest.
                match idx.get(&hash) {
                    Some(&existing_id) if obj.state == BlobState::Published => {
                        let existing_published = self
                            .meta
                            .get_object(existing_id)
                            .ok()
                            .flatten()
                            .is_some_and(|o| o.state == BlobState::Published);
                        if !existing_published {
                            idx.insert(hash, obj.blob_id);
                        }
                    }
                    None => {
                        idx.insert(hash, obj.blob_id);
                    }
                    _ => {}
                }
            }
        }
        *init = true;
        Ok(())
    }

    fn lookup_active_blob_by_hash(&self, hash: &[u8; 32]) -> FsResult<Option<BlobId>> {
        self.ensure_hash_index()?;
        let candidate = self.hash_index.read().get(hash).copied();
        let Some(bid) = candidate else {
            return Ok(None);
        };
        if let Some(obj) = self.meta.get_object(bid)? {
            if matches!(obj.state, BlobState::Published | BlobState::Staged) {
                return Ok(Some(bid));
            }
        }
        // Stale entry; remove and report absent.
        self.hash_index.write().remove(hash);
        Ok(None)
    }

    fn stage_verified_bytes(&self, content_hash: [u8; 32], data: &[u8]) -> FsResult<BlobId> {
        let bid = self.blob.allocate_blob_id();
        let loc = self.blob.write_blob(bid, data, ReserveClass::UserWrite)?;
        self.blob.sync_staged()?;
        self.meta.put_object(ObjectRecord {
            blob_id: bid,
            state: BlobState::Staged,
            location: loc,
            size: data.len() as u64,
            exclusive_workspace_id: None,
            created_rev: 0,
            storage_tier: Default::default(),
            content_hash: None,
            security_domain: None,
        })?;
        self.hash_index.write().insert(content_hash, bid);
        Ok(bid)
    }

    fn read_commit_inode_bytes(&self, commit: CommitId, inode_id: InodeId) -> FsResult<Vec<u8>> {
        let export = self.meta.export_commit_tree(commit)?;
        let inode = export
            .inodes
            .into_iter()
            .find(|m| m.id == inode_id)
            .ok_or(FsError::NotFound)?;
        read_exported_inode_bytes(self.meta.as_ref(), self.blob.as_ref(), &inode)
    }
}

impl SyncTransport for LocalPoolSyncTransport {
    fn target_negotiate(&self, req: SyncNegotiationRequest) -> FsResult<SyncNegotiationResponse> {
        let branch = self
            .meta
            .get_branch(req.target_branch)?
            .ok_or(FsError::NotFound)?;
        let target_anchors = self.meta.list_sync_anchors(branch.volume_id)?;
        let shared_anchor = req.anchor_label.as_ref().and_then(|label| {
            target_anchors
                .iter()
                .find(|a| &a.label == label)
                .cloned()
        });

        let mut known_commits = BTreeSet::new();
        let mut queue = std::collections::VecDeque::new();
        known_commits.insert(branch.head_commit);
        queue.push_back(branch.head_commit);
        while let Some(cid) = queue.pop_front() {
            if let Some(node) = self.meta.get_commit(cid)? {
                for &p in &node.parents {
                    if known_commits.insert(p) {
                        queue.push_back(p);
                    }
                }
            }
        }
        for anc in &target_anchors {
            known_commits.insert(anc.commit_id);
        }

        self.ensure_hash_index()?;
        let existing_blobs: Vec<ExistingBlobEntry> = self
            .hash_index
            .read()
            .iter()
            .map(|(h, bid)| ExistingBlobEntry {
                content_hash: *h,
                blob_id: *bid,
            })
            .collect();

        Ok(SyncNegotiationResponse {
            target_volume: branch.volume_id,
            target_branch: branch.id,
            target_head: branch.head_commit,
            target_epoch: branch.epoch,
            shared_anchor,
            target_anchors,
            known_commits,
            existing_blobs,
        })
    }

    fn target_check_blobs(&self, content_hashes: &[[u8; 32]]) -> FsResult<Vec<Option<BlobId>>> {
        let mut out = Vec::with_capacity(content_hashes.len());
        for h in content_hashes {
            out.push(self.lookup_active_blob_by_hash(h)?);
        }
        Ok(out)
    }

    fn target_stage_blob(&self, req: StageBlobRequest) -> FsResult<BlobId> {
        let actual_hash = *blake3::hash(&req.data).as_bytes();
        if actual_hash != req.content_hash {
            return Err(FsError::CorruptionDetected(format!(
                "staged blob {:?} BLAKE3 digest mismatch",
                req.source_blob_id
            )));
        }
        if let Some(existing) = self.lookup_active_blob_by_hash(&req.content_hash)? {
            return Ok(existing);
        }
        self.stage_verified_bytes(req.content_hash, &req.data)
    }

    fn target_fetch_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.meta.export_commit_tree(commit)
    }

    fn target_fastcdc_chunks(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &FastCdcConfig,
    ) -> FsResult<Vec<FastCdcChunk>> {
        let bytes = self.read_commit_inode_bytes(commit, inode_id)?;
        let chunker = FastCdcChunker::new(*config)?;
        Ok(chunker.chunk(&bytes))
    }

    fn target_apply_fastcdc_delta(&self, req: ApplyFastCdcDeltaRequest) -> FsResult<BlobId> {
        let base_bytes = self.read_commit_inode_bytes(req.base_commit, req.base_inode_id)?;
        let reconstructed = apply_fastcdc_delta(&base_bytes, &req.delta)?;
        let actual_hash = *blake3::hash(&reconstructed).as_bytes();
        if actual_hash != req.expected_full_hash {
            return Err(FsError::CorruptionDetected(format!(
                "FastCDC reconstructed inode {:?} BLAKE3 digest mismatch",
                req.source_inode_id
            )));
        }
        if let Some(existing) = self.lookup_active_blob_by_hash(&req.expected_full_hash)? {
            return Ok(existing);
        }
        self.stage_verified_bytes(req.expected_full_hash, &reconstructed)
    }

    fn target_rsync_signatures(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<RsyncBlockSignature>> {
        let bytes = self.read_commit_inode_bytes(commit, inode_id)?;
        RsyncRollingDelta::compute_signatures(&bytes, config)
    }

    fn target_apply_rsync_delta(&self, req: ApplyRsyncDeltaRequest) -> FsResult<BlobId> {
        let base_bytes = self.read_commit_inode_bytes(req.base_commit, req.base_inode_id)?;
        let reconstructed = apply_delta_ops(&base_bytes, &req.ops, req.max_frame_bytes)?;
        let actual_hash = *blake3::hash(&reconstructed).as_bytes();
        if actual_hash != req.expected_full_hash {
            return Err(FsError::CorruptionDetected(format!(
                "rsync reconstructed inode {:?} BLAKE3 digest mismatch",
                req.source_inode_id
            )));
        }
        if let Some(existing) = self.lookup_active_blob_by_hash(&req.expected_full_hash)? {
            return Ok(existing);
        }
        self.stage_verified_bytes(req.expected_full_hash, &reconstructed)
    }

    fn target_stage_commit(&self, req: StageCommitRequest) -> FsResult<CommitId> {
        let branch = self
            .meta
            .get_branch(req.target_branch)?
            .ok_or(FsError::NotFound)?;

        let mut export = req.export;
        export.node.volume_id = branch.volume_id;
        export.node.branch_id = req.target_branch;

        for parent in &mut export.node.parents {
            if let Some(&mapped) = req.commit_id_map.get(parent) {
                *parent = mapped;
            }
        }

        if let Some(existing) = self.meta.get_commit(export.node.id)? {
            if existing.volume_id == branch.volume_id
                && existing.lineage_id == export.node.lineage_id
                && existing.created_ns == export.node.created_ns
                && existing.message == export.node.message
            {
                return Ok(existing.id);
            }
            export.node.id = CommitId(self.meta.allocate_ids(1)?);
        }

        let mut max_ino = 0u64;
        for inode in &mut export.inodes {
            max_ino = max_ino.max(inode.id.0);
            if let Some(override_extents) = req.delta_reconstructed_extents.get(&inode.id) {
                inode.inline_data = None;
                inode.extents = override_extents.clone();
            } else {
                for ext in &mut inode.extents {
                    if let Some(&mapped_bid) = req.staged_blob_map.get(&ext.blob_id) {
                        ext.blob_id = mapped_bid;
                    } else if self.meta.get_object(ext.blob_id)?.is_none() {
                        return Err(FsError::CorruptionDetected(format!(
                            "missing target blob {:?} for staged commit {:?}",
                            ext.blob_id, export.node.id
                        )));
                    }
                }
            }
        }

        let target_cid = export.node.id;
        self.meta.import_commit_snapshot(export)?;

        // Keep target metadata ID allocator strictly above imported inode IDs.
        let probe = self.meta.allocate_ids(1)?;
        if probe <= max_ino {
            let _ = self.meta.allocate_ids(max_ino - probe + 1)?;
        }

        Ok(target_cid)
    }

    fn target_publish(&self, req: PublishSyncRequest) -> FsResult<SyncPublishResponse> {
        let branch = self
            .meta
            .get_branch(req.target_branch)?
            .ok_or(FsError::NotFound)?;

        if branch.epoch != req.expected_target_epoch {
            return Err(FsError::StaleEpoch);
        }
        if branch.head_commit != req.expected_target_head {
            return Err(FsError::SyncDiverged(format!(
                "target branch {:?} head {:?} != expected {:?}",
                req.target_branch, branch.head_commit, req.expected_target_head
            )));
        }

        let mut transitioned = Vec::new();
        for &bid in &req.staged_blob_ids {
            if let Some(obj) = self.meta.get_object(bid)? {
                if obj.state == BlobState::Staged {
                    let _ = self.meta.transition_object_state(
                        bid,
                        BlobState::Staged,
                        BlobState::Published,
                    )?;
                    transitioned.push(bid);
                }
            }
        }

        let updated = match self.meta.advance_branch_head_checked(
            req.target_branch,
            req.expected_target_head,
            req.expected_target_epoch,
            req.new_head_commit,
            req.summary,
            req.now_ns,
        ) {
            Ok(meta) => meta,
            Err(e) => {
                for bid in transitioned {
                    let _ = self.meta.transition_object_state(
                        bid,
                        BlobState::Published,
                        BlobState::Retired,
                    );
                }
                return Err(e);
            }
        };

        let anchor = if let Some(label) = req.anchor_label {
            let existing = self
                .meta
                .list_sync_anchors(updated.volume_id)?
                .into_iter()
                .find(|a| a.label == label);
            let anchor_id = match existing {
                Some(a) => a.anchor_id,
                None => self.meta.allocate_ids(1)?,
            };
            let anc = SyncAnchor {
                anchor_id,
                volume_id: updated.volume_id,
                commit_id: req.new_head_commit,
                label,
            };
            self.meta.register_sync_anchor(anc.clone())?;
            Some(anc)
        } else {
            None
        };

        Ok(SyncPublishResponse {
            branch: updated,
            published_commit: req.new_head_commit,
            anchor,
        })
    }

    fn target_retire_staged_blobs(&self, blob_ids: &[BlobId]) -> FsResult<()> {
        for &bid in blob_ids {
            if let Some(obj) = self.meta.get_object(bid)? {
                if obj.state == BlobState::Staged {
                    let _ = self.meta.transition_object_state(
                        bid,
                        BlobState::Staged,
                        BlobState::Retired,
                    );
                }
            }
        }
        Ok(())
    }

    fn fetch_branch_meta(&self, branch: BranchId) -> FsResult<BranchMeta> {
        self.meta.get_branch(branch)?.ok_or(FsError::NotFound)
    }

    fn fetch_blob(&self, blob_id: BlobId) -> FsResult<Bytes> {
        let obj = self.meta.get_object(blob_id)?.ok_or(FsError::NotFound)?;
        self.blob.read_blob(&obj.location)
    }
}

/// Fault-injecting wrapper around any [`SyncTransport`] for deterministic drop, mid-transfer crash,
/// and target divergence tests (`SYN-006`, `INV-015`).
pub struct FaultInjectingSyncTransport {
    inner: Arc<dyn SyncTransport>,
    fail_after_blobs: Mutex<Option<usize>>,
    fail_before_publish: AtomicBool,
    simulate_target_divergence: AtomicBool,
    blob_calls: AtomicUsize,
    delta_calls: AtomicUsize,
    publish_calls: AtomicUsize,
    bytes_sent: AtomicU64,
}

impl FaultInjectingSyncTransport {
    pub fn new(inner: Arc<dyn SyncTransport>) -> Self {
        Self {
            inner,
            fail_after_blobs: Mutex::new(None),
            fail_before_publish: AtomicBool::new(false),
            simulate_target_divergence: AtomicBool::new(false),
            blob_calls: AtomicUsize::new(0),
            delta_calls: AtomicUsize::new(0),
            publish_calls: AtomicUsize::new(0),
            bytes_sent: AtomicU64::new(0),
        }
    }

    pub fn inner(&self) -> &Arc<dyn SyncTransport> {
        &self.inner
    }

    pub fn set_fail_after_blobs(&self, limit: Option<usize>) {
        *self.fail_after_blobs.lock() = limit;
    }

    pub fn set_fail_before_publish(&self, fail: bool) {
        self.fail_before_publish.store(fail, Ordering::SeqCst);
    }

    pub fn set_simulate_target_divergence(&self, diverge: bool) {
        self.simulate_target_divergence
            .store(diverge, Ordering::SeqCst);
    }

    pub fn clear_faults(&self) {
        *self.fail_after_blobs.lock() = None;
        self.fail_before_publish.store(false, Ordering::SeqCst);
        self.simulate_target_divergence
            .store(false, Ordering::SeqCst);
    }

    pub fn reset_counters(&self) {
        self.blob_calls.store(0, Ordering::SeqCst);
        self.delta_calls.store(0, Ordering::SeqCst);
        self.publish_calls.store(0, Ordering::SeqCst);
        self.bytes_sent.store(0, Ordering::SeqCst);
    }

    pub fn blob_calls(&self) -> usize {
        self.blob_calls.load(Ordering::SeqCst)
    }

    pub fn delta_calls(&self) -> usize {
        self.delta_calls.load(Ordering::SeqCst)
    }

    pub fn publish_calls(&self) -> usize {
        self.publish_calls.load(Ordering::SeqCst)
    }

    pub fn bytes_sent(&self) -> u64 {
        self.bytes_sent.load(Ordering::SeqCst)
    }

    fn check_blob_fault(&self) -> FsResult<()> {
        let guard = self.fail_after_blobs.lock();
        let idx = self.blob_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(limit) = *guard {
            if idx >= limit {
                return Err(FsError::Io(format!(
                    "injected mid-transfer fault after {limit} blob(s)"
                )));
            }
        }
        Ok(())
    }
}

impl SyncTransport for FaultInjectingSyncTransport {
    fn target_negotiate(&self, req: SyncNegotiationRequest) -> FsResult<SyncNegotiationResponse> {
        self.inner.target_negotiate(req)
    }

    fn target_check_blobs(&self, content_hashes: &[[u8; 32]]) -> FsResult<Vec<Option<BlobId>>> {
        self.inner.target_check_blobs(content_hashes)
    }

    fn target_stage_blob(&self, req: StageBlobRequest) -> FsResult<BlobId> {
        self.check_blob_fault()?;
        let len = req.data.len() as u64;
        let res = self.inner.target_stage_blob(req)?;
        self.bytes_sent.fetch_add(len, Ordering::SeqCst);
        Ok(res)
    }

    fn target_fetch_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.inner.target_fetch_commit_tree(commit)
    }

    fn target_fastcdc_chunks(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &FastCdcConfig,
    ) -> FsResult<Vec<FastCdcChunk>> {
        self.inner.target_fastcdc_chunks(commit, inode_id, config)
    }

    fn target_apply_fastcdc_delta(&self, req: ApplyFastCdcDeltaRequest) -> FsResult<BlobId> {
        self.check_blob_fault()?;
        self.delta_calls.fetch_add(1, Ordering::SeqCst);
        let wire = req.delta.wire_payload_bytes();
        let res = self.inner.target_apply_fastcdc_delta(req)?;
        self.bytes_sent.fetch_add(wire, Ordering::SeqCst);
        Ok(res)
    }

    fn target_rsync_signatures(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<RsyncBlockSignature>> {
        self.inner
            .target_rsync_signatures(commit, inode_id, config)
    }

    fn target_apply_rsync_delta(&self, req: ApplyRsyncDeltaRequest) -> FsResult<BlobId> {
        self.check_blob_fault()?;
        self.delta_calls.fetch_add(1, Ordering::SeqCst);
        let wire = delta_ops_literal_bytes(&req.ops);
        let res = self.inner.target_apply_rsync_delta(req)?;
        self.bytes_sent.fetch_add(wire, Ordering::SeqCst);
        Ok(res)
    }

    fn target_stage_commit(&self, req: StageCommitRequest) -> FsResult<CommitId> {
        self.inner.target_stage_commit(req)
    }

    fn target_publish(&self, req: PublishSyncRequest) -> FsResult<SyncPublishResponse> {
        self.publish_calls.fetch_add(1, Ordering::SeqCst);
        if self.simulate_target_divergence.load(Ordering::SeqCst) {
            return Err(FsError::SyncDiverged(
                "injected fault: simulated target divergence before publish".into(),
            ));
        }
        if self.fail_before_publish.load(Ordering::SeqCst) {
            return Err(FsError::Io(
                "injected fault: transport dropped before publish".into(),
            ));
        }
        self.inner.target_publish(req)
    }

    fn target_retire_staged_blobs(&self, blob_ids: &[BlobId]) -> FsResult<()> {
        self.inner.target_retire_staged_blobs(blob_ids)
    }

    fn fetch_branch_meta(&self, branch: BranchId) -> FsResult<BranchMeta> {
        self.inner.fetch_branch_meta(branch)
    }

    fn fetch_blob(&self, blob_id: BlobId) -> FsResult<Bytes> {
        self.inner.fetch_blob(blob_id)
    }
}

pub(crate) fn read_exported_inode_bytes(
    meta: &dyn MetadataStore,
    blob: &dyn BlobStore,
    inode: &InodeMeta,
) -> FsResult<Vec<u8>> {
    if inode.kind != NodeKind::File {
        return Ok(Vec::new());
    }
    let total = usize::try_from(inode.size)
        .map_err(|_| FsError::InvalidArgument("file size exceeds addressable usize".into()))?;
    let mut out = vec![0u8; total];
    if let Some(ref inline) = inode.inline_data {
        let copy_len = total.min(inline.len());
        out[..copy_len].copy_from_slice(&inline[..copy_len]);
        return Ok(out);
    }
    for ext in &inode.extents {
        if ext.len == 0 || ext.logical_offset >= inode.size {
            continue;
        }
        let avail = (inode.size - ext.logical_offset).min(ext.len) as usize;
        let obj = meta
            .get_object(ext.blob_id)?
            .ok_or_else(|| FsError::CorruptionDetected("dangling extent blob_id".into()))?;
        let slice = blob.read_blob_range(&obj.location, ext.blob_offset, avail)?;
        let dst = ext.logical_offset as usize;
        let copy_len = slice.len().min(avail);
        out[dst..dst + copy_len].copy_from_slice(&slice[..copy_len]);
    }
    Ok(out)
}
