use fs_core::{
    AutoSyncPolicy, AutoSyncTrigger, BranchId, ChangeFeedHub, ChangeSummary, CommitId,
    ConflictPolicy, DurabilityMode, FencingToken, FsError, Generation, InodeId, InodeMeta,
    LeaseGuard, LeaseId, MetaOp, MetadataStore, MutationPlan, OperationId, PoolId,
    PoolReservesConfig, ROOT_INODE_ID, ReadCheck, VolumeId,
};
use fs_storage::{MemoryBlobStore, MemoryMetadataStore};
use fs_sync::{
    AutoSyncScheduler, BidirectionalSyncEngine, BidirectionalSyncOptions, DivergenceState,
    LocalPoolSyncTransport, SyncEngine, SyncOptions,
};
use std::sync::Arc;

fn write_inline_file(
    meta: &dyn MetadataStore,
    branch_id: BranchId,
    op_id: u64,
    ino_id: u64,
    name: &str,
    content: &[u8],
) {
    let b = meta.get_branch(branch_id).unwrap().unwrap();
    let existing = meta.lookup_dentry(branch_id, ROOT_INODE_ID, name).unwrap();
    let mut ops = Vec::new();
    let mut checks = Vec::new();
    if let Some(eid) = existing {
        let mut m = meta.get_inode(branch_id, eid).unwrap().unwrap();
        m.size = content.len() as u64;
        m.inline_data = Some(content.to_vec());
        m.content_rev.0 += 1;
        checks.push(ReadCheck::DentryExists(ROOT_INODE_ID, name.into(), eid));
        ops.push(MetaOp::PutInode(m));
    } else {
        let mut m = InodeMeta::new_file(InodeId(ino_id), Generation(1), 0o644, 100);
        m.size = content.len() as u64;
        m.inline_data = Some(content.to_vec());
        checks.push(ReadCheck::DentryAbsent(ROOT_INODE_ID, name.into()));
        ops.push(MetaOp::PutInode(m));
        ops.push(MetaOp::PutDentry {
            parent: ROOT_INODE_ID,
            name: name.into(),
            target: InodeId(ino_id),
        });
    }
    let digest = MutationPlan::compute_digest(branch_id, b.epoch, &checks, &ops);
    let plan = MutationPlan {
        op_id: OperationId(op_id),
        payload_digest: digest,
        branch_id,
        expected_epoch: b.epoch,
        durability: DurabilityMode::Volatile,
        checks,
        ops,
    };
    meta.apply_plan(plan).unwrap();
}

fn read_file_content(
    meta: &dyn MetadataStore,
    blob: &dyn fs_core::BlobStore,
    branch: BranchId,
    name: &str,
) -> Option<Vec<u8>> {
    let mut cur = ROOT_INODE_ID;
    for seg in name.trim_start_matches('/').split('/').filter(|s| !s.is_empty()) {
        cur = meta.lookup_dentry(branch, cur, seg).unwrap()?;
    }
    let ino = cur;
    let inode_meta = meta.get_inode(branch, ino).unwrap()?;
    if let Some(ref inline) = inode_meta.inline_data {
        return Some(inline.clone());
    }
    let mut buf = vec![0u8; inode_meta.size as usize];
    for ext in &inode_meta.extents {
        let obj = meta.get_object(ext.blob_id).unwrap().unwrap();
        let bytes = blob
            .read_blob_range(&obj.location, ext.blob_offset, ext.len as usize)
            .unwrap();
        let start = ext.logical_offset as usize;
        let end = (start + bytes.len()).min(buf.len());
        buf[start..end].copy_from_slice(&bytes[..end - start]);
    }
    Some(buf)
}

fn setup_paired_peers() -> (
    Arc<MemoryMetadataStore>,
    Arc<MemoryBlobStore>,
    BranchId,
    Arc<MemoryMetadataStore>,
    Arc<MemoryBlobStore>,
    BranchId,
    CommitId,
) {
    let m1 = Arc::new(MemoryMetadataStore::new(PoolId(1)));
    let b1 = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let (br1, _c0) = m1.init_volume(VolumeId(1), 0o755, 10).unwrap();
    write_inline_file(m1.as_ref(), br1, 1, 200, "shared.txt", b"line1\nline2\nline3\n");
    let c_base = m1
        .publish_commit(br1, Some("base".into()), ChangeSummary::default(), 20)
        .unwrap()
        .id;

    let m2 = Arc::new(MemoryMetadataStore::new(PoolId(2)));
    let b2 = Arc::new(MemoryBlobStore::new(PoolReservesConfig::default()));
    let (br2, _) = m2.init_volume(VolumeId(1), 0o755, 10).unwrap();

    // Seed peer 2 from peer 1 via initial SyncEngine
    let t2 = LocalPoolSyncTransport::new(m2.clone(), b2.clone());
    SyncEngine::new(m1.clone(), b1.clone())
        .sync_commit(c_base, &t2, br2, SyncOptions::default(), 30)
        .unwrap();

    (m1, b1, br1, m2, b2, br2, c_base)
}

#[test]
fn t0006_bidirectional_auto_merge_fast_forward_and_fail_and_stage() {
    let (m1, b1, br1, m2, b2, br2, _) = setup_paired_peers();
    let engine = BidirectionalSyncEngine::new(m1.clone(), b1.clone());
    let remote = LocalPoolSyncTransport::new(m2.clone(), b2.clone());

    // 1. InSync initially
    let r0 = engine
        .sync_bidirectional(br1, &remote, br2, BidirectionalSyncOptions::default(), 40)
        .unwrap();
    assert_eq!(r0.state, DivergenceState::InSync);

    // 2. Peer 2 advances -> FastForwardLocal
    write_inline_file(m2.as_ref(), br2, 2, 300, "from_p2.txt", b"p2");
    m2.publish_commit(br2, Some("p2".into()), ChangeSummary::default(), 50)
        .unwrap();
    let r1 = engine
        .sync_bidirectional(br1, &remote, br2, BidirectionalSyncOptions::default(), 60)
        .unwrap();
    assert!(matches!(r1.state, DivergenceState::FastForwardLocal { .. }));
    assert_eq!(
        read_file_content(m1.as_ref(), b1.as_ref(), br1, "from_p2.txt").as_deref(),
        Some(b"p2".as_slice())
    );

    // 3. Disjoint divergence -> clean 3-way auto-merge
    write_inline_file(m1.as_ref(), br1, 3, 210, "left.txt", b"left");
    m1.publish_commit(br1, Some("left".into()), ChangeSummary::default(), 70)
        .unwrap();
    write_inline_file(m2.as_ref(), br2, 4, 310, "right.txt", b"right");
    m2.publish_commit(br2, Some("right".into()), ChangeSummary::default(), 80)
        .unwrap();

    let r2 = engine
        .sync_bidirectional(br1, &remote, br2, BidirectionalSyncOptions::default(), 90)
        .unwrap();
    assert!(matches!(r2.state, DivergenceState::Diverged { .. }));
    assert!(r2.published_commit.is_some());
    assert!(r2.staged_session_id.is_none());
    assert!(r2.synced_anchors);
    assert_eq!(
        read_file_content(m1.as_ref(), b1.as_ref(), br1, "right.txt").as_deref(),
        Some(b"right".as_slice())
    );
    assert_eq!(
        read_file_content(m2.as_ref(), b2.as_ref(), br2, "left.txt").as_deref(),
        Some(b"left".as_slice())
    );

    // 4. Overlapping edits under default FailAndStage preserve BOTH peer HEADs (INV-015, INV-016)
    write_inline_file(m1.as_ref(), br1, 5, 220, "shared.txt", b"left-edit\nline2\nline3\n");
    let h1_before = m1
        .publish_commit(br1, Some("left-conflict".into()), ChangeSummary::default(), 100)
        .unwrap()
        .id;
    write_inline_file(m2.as_ref(), br2, 6, 320, "shared.txt", b"right-edit\nline2\nline3\n");
    let h2_before = m2
        .publish_commit(br2, Some("right-conflict".into()), ChangeSummary::default(), 110)
        .unwrap()
        .id;

    let r3 = engine
        .sync_bidirectional(br1, &remote, br2, BidirectionalSyncOptions::default(), 120)
        .unwrap();
    assert!(r3.staged_session_id.is_some());
    assert_eq!(r3.conflicts_count, 1);
    assert!(r3.published_commit.is_none());
    assert_eq!(m1.get_branch(br1).unwrap().unwrap().head_commit, h1_before);
    assert_eq!(m2.get_branch(br2).unwrap().unwrap().head_commit, h2_before);

    // 5. DuplicateConflictCopy policy converges both peers and retains conflict copy
    let mut copy_opts = BidirectionalSyncOptions::default();
    copy_opts.conflict_policy = ConflictPolicy::DuplicateConflictCopy;
    copy_opts.device_id = "devA".into();
    let r4 = engine
        .sync_bidirectional(br1, &remote, br2, copy_opts, 130)
        .unwrap();
    assert!(r4.published_commit.is_some());
    assert_eq!(r4.conflict_copies.len(), 1);
    assert_eq!(
        read_file_content(m2.as_ref(), b2.as_ref(), br2, "shared.txt").as_deref(),
        Some(b"left-edit\nline2\nline3\n".as_slice())
    );
    assert_eq!(
        read_file_content(m2.as_ref(), b2.as_ref(), br2, &r4.conflict_copies[0]).as_deref(),
        Some(b"right-edit\nline2\nline3\n".as_slice())
    );
}

#[test]
fn t0006_auto_sync_scheduler_change_feed_lease_guard_and_backoff() {
    let (m1, b1, br1, m2, b2, br2, _) = setup_paired_peers();
    let engine = Arc::new(BidirectionalSyncEngine::new(m1.clone(), b1.clone()));
    let remote = Arc::new(LocalPoolSyncTransport::new(m2.clone(), b2.clone()));

    // Lease validation failure triggers StaleLease and scheduler backoff
    let mut bad_opts = BidirectionalSyncOptions::default();
    bad_opts.local_lease = Some(LeaseGuard {
        lease_id: LeaseId(1),
        fencing_token: FencingToken(1),
    });
    bad_opts.lease_validator = Some(Arc::new(|g| {
        Err(FsError::StaleLease {
            lease_id: g.lease_id.0,
            fencing_token: g.fencing_token.0,
            reason: "fenced".into(),
        })
    }));
    let sched_fail = AutoSyncScheduler::new(
        engine.clone(),
        remote.clone(),
        br1,
        br2,
        AutoSyncPolicy::default(),
        bad_opts,
    );
    assert!(matches!(
        sched_fail.run_once(1_000_000_000),
        Err(FsError::StaleLease { .. })
    ));
    assert_eq!(sched_fail.stats().backoff_events, 1);
    // Immediate retry during backoff window skips cleanly
    assert!(sched_fail.run_once(1_001_000_000).unwrap().is_none());

    // ChangeFeed-triggered scheduler with debounce converges edits
    let hub = Arc::new(ChangeFeedHub::default());
    let sub_id = hub.subscribe(br1, Default::default(), 64);
    let policy = AutoSyncPolicy {
        trigger: AutoSyncTrigger::ChangeFeed { debounce_ms: 20 },
        conflict_policy: ConflictPolicy::OursWins,
        ..Default::default()
    };
    let sched = AutoSyncScheduler::new(
        engine,
        remote,
        br1,
        br2,
        policy,
        BidirectionalSyncOptions::default(),
    );
    write_inline_file(m1.as_ref(), br1, 10, 400, "auto.txt", b"hello-auto");
    let c = m1
        .publish_commit(br1, Some("auto".into()), ChangeSummary::default(), 200)
        .unwrap();
    hub.publish_entry(&fs_core::ChangeFeedEntry {
        seq: 1,
        branch_id: br1,
        epoch: m1.get_branch(br1).unwrap().unwrap().epoch,
        commit_id: c.id,
        summary: ChangeSummary::default(),
        created_ns: 200,
    });
    assert_eq!(sched.poll_feed_hub(&hub, sub_id, 1_000_000_000), 1);
    // Before debounce elapsed -> deferred
    assert!(sched.run_once(1_005_000_000).unwrap().is_none());
    // After debounce elapsed -> syncs peer 2
    let out = sched.run_once(1_030_000_000).unwrap().unwrap();
    assert!(out.published_commit.is_some());
    assert_eq!(
        read_file_content(m2.as_ref(), b2.as_ref(), br2, "auto.txt").as_deref(),
        Some(b"hello-auto".as_slice())
    );
}
