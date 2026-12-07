use proto_common::{
    BranchEpoch, BranchId, DurabilityMode, FsError, InodeGen, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, OperationId, SnapshotId, TxOutcome, WorkspaceId,
};
use proto_meta::MemTreeWalEngine;
use proto_txg::TxgEngine;
use proto_workspace::{BatchOp, QuotaConfig, WorkspaceManager};
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn apply_batch_is_all_or_nothing_on_mid_batch_quota_or_conflict() {
    let tmp = tempdir().unwrap();
    let meta = Arc::new(
        MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Writeback, 10_000).unwrap(),
    );
    // Populate 1 shared base file in branch 0, then snapshot
    let mut base_inode = InodeMeta::new_file(InodeId(10), InodeGen(1), 0o644);
    base_inode.size = 1000;
    base_inode.inline_data = Some(vec![0x11u8; 1000]);
    let p0 = MutationPlan::new(
        OperationId(1),
        WorkspaceId(0),
        BranchId(0),
        BranchEpoch(1),
        vec![],
        vec![
            MetaOp::CreateInode { inode: base_inode },
            MetaOp::PutDentry {
                parent: InodeId(1),
                name: "shared.txt".into(),
                target: InodeId(10),
            },
        ],
    );
    assert!(matches!(meta.apply_plan(&p0), TxOutcome::Committed { .. }));
    meta.create_snapshot(BranchId(0), SnapshotId(1)).unwrap();

    let txg = Arc::new(TxgEngine::new(Arc::clone(&meta), 64, 32));
    let mgr = WorkspaceManager::new(Arc::clone(&meta), Arc::clone(&txg), 8);

    // Tight exclusive budget = 500 bytes
    let ws = mgr
        .fork_workspace(
            SnapshotId(1),
            true,
            QuotaConfig {
                logical_bytes_limit: 5000,
                logical_inodes_limit: 100,
                exclusive_write_budget_bytes: 500,
            },
        )
        .unwrap();
    let b = mgr.branch_of(ws).unwrap();

    // Batch creates a.txt (200 B, fits) then tries b.txt (400 B, exceeds 500 B budget!).
    // INV-030: neither a.txt nor b.txt may be visible!
    let err = mgr
        .apply_batch(
            ws,
            vec![
                BatchOp::CreateFile {
                    name: "a.txt".into(),
                    data: vec![1u8; 200],
                },
                BatchOp::CreateFile {
                    name: "b.txt".into(),
                    data: vec![2u8; 400],
                },
            ],
        )
        .unwrap_err();
    assert_eq!(err, FsError::NoSpace);
    assert_eq!(meta.lookup_dentry(b, InodeId(1), "a.txt").unwrap(), None);
    assert_eq!(meta.lookup_dentry(b, InodeId(1), "b.txt").unwrap(), None);

    // Valid batch succeeds atomically
    mgr.apply_batch(
        ws,
        vec![
            BatchOp::CreateFile {
                name: "a.txt".into(),
                data: vec![1u8; 200],
            },
            BatchOp::CreateFile {
                name: "c.txt".into(),
                data: vec![3u8; 200],
            },
        ],
    )
    .unwrap();
    assert!(meta.lookup_dentry(b, InodeId(1), "a.txt").unwrap().is_some());
    assert!(meta.lookup_dentry(b, InodeId(1), "c.txt").unwrap().is_some());

    // Deleting shared.txt drops logical bytes by 1000, but Exclusive Write Budget stays 400!
    let q_before = mgr.quota_of(ws).unwrap();
    assert_eq!(q_before.logical_bytes_used, 1400);
    assert_eq!(q_before.exclusive_written_bytes, 400);
    mgr.apply_batch(
        ws,
        vec![BatchOp::DeleteFile {
            name: "shared.txt".into(),
        }],
    )
    .unwrap();
    let q_after = mgr.quota_of(ws).unwrap();
    assert_eq!(q_after.logical_bytes_used, 400);
    assert_eq!(q_after.exclusive_written_bytes, 400);

    drop(txg);
}

#[test]
fn ephemeral_turn_checkpoint_rollback_promote_and_watch_resync() {
    let tmp = tempdir().unwrap();
    let meta = Arc::new(
        MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Writeback, 10_000).unwrap(),
    );
    meta.create_snapshot(BranchId(0), SnapshotId(1)).unwrap();
    let txg = Arc::new(TxgEngine::new(Arc::clone(&meta), 64, 32));
    let mgr = WorkspaceManager::new(Arc::clone(&meta), Arc::clone(&txg), 3);

    let ws = mgr
        .fork_workspace(SnapshotId(1), false, QuotaConfig::default())
        .unwrap();
    let b = mgr.branch_of(ws).unwrap();

    mgr.apply_batch(
        ws,
        vec![BatchOp::CreateFile {
            name: "step1.txt".into(),
            data: b"good".to_vec(),
        }],
    )
    .unwrap();
    let (ev1, cur1) = mgr.watch_commits(b, None).unwrap();
    assert_eq!(ev1.len(), 1);

    let ckpt = mgr.create_ephemeral_checkpoint(ws).unwrap();

    // Agent makes bad edit, then rolls back to checkpoint!
    mgr.apply_batch(
        ws,
        vec![BatchOp::CreateFile {
            name: "bad.txt".into(),
            data: b"oops".to_vec(),
        }],
    )
    .unwrap();
    assert!(meta.lookup_dentry(b, InodeId(1), "bad.txt").unwrap().is_some());

    let new_epoch = mgr.rollback_to_ephemeral_checkpoint(ws, ckpt).unwrap();
    assert_eq!(new_epoch.0, 2);
    assert!(meta.lookup_dentry(b, InodeId(1), "bad.txt").unwrap().is_none());
    assert!(meta.lookup_dentry(b, InodeId(1), "step1.txt").unwrap().is_some());

    // Old watch cursor crossed Rollback -> MUST return ResyncRequired (INV-027)
    assert_eq!(mgr.watch_commits(b, Some(cur1)), Err(FsError::ResyncRequired));

    // Promote checkpoint to durable Snapshot (INV-005)
    mgr.promote_checkpoint_to_snapshot(ckpt, SnapshotId(99)).unwrap();
    assert!(meta
        .lookup_snapshot_dentry(SnapshotId(99), InodeId(1), "step1.txt")
        .unwrap()
        .is_some());

    // Ring buffer overflow check (> max_feed_len=3)
    let (_, fresh_cur) = mgr.watch_commits(b, None).unwrap();
    for i in 0..5 {
        mgr.apply_batch(
            ws,
            vec![BatchOp::CreateFile {
                name: format!("ring_{i}"),
                data: b"x".to_vec(),
            }],
        )
        .unwrap();
    }
    assert_eq!(
        mgr.watch_commits(b, Some(fresh_cur)),
        Err(FsError::ResyncRequired)
    );

    drop(txg);
}
