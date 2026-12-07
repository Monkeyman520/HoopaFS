use proto_common::{
    BranchEpoch, BranchId, DurabilityMode, FsError, InodeGen, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, OperationId, Predicate, RemoteSimBackend, TxOutcome, WorkspaceId,
};
use proto_meta::MemTreeWalEngine;
use proto_remote_sim::{RemoteSimConfig, RemoteSimEngine};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn create_file_plan(op_id: u64, name: &str, inode_id: u64) -> MutationPlan {
    let mut p = MutationPlan::new(
        OperationId(op_id),
        WorkspaceId(1),
        BranchId(0),
        BranchEpoch(1),
        vec![Predicate::NotExists {
            parent: InodeId(1),
            name: name.into(),
        }],
        vec![
            MetaOp::CreateInode {
                inode: InodeMeta::new_file(InodeId(inode_id), InodeGen(1), 0o644),
            },
            MetaOp::PutDentry {
                parent: InodeId(1),
                name: name.into(),
                target: InodeId(inode_id),
            },
        ],
    );
    p.payload_digest = RemoteSimEngine::<MemTreeWalEngine>::compute_plan_digest(&p);
    p
}

#[test]
fn unknown_commit_response_resolves_idempotently_without_duplicate_mutation() {
    let meta = Arc::new(MemTreeWalEngine::new_volatile());
    let cfg = RemoteSimConfig {
        base_rtt_ms: 0,
        jitter_ms: 0,
        drop_response_prob: 1.0, // Always drop commit response -> Unknown
        lease_ttl_ms: 5_000,
        ..Default::default()
    };
    let remote = RemoteSimEngine::open_checked(Arc::clone(&meta), cfg, DurabilityMode::Writeback).unwrap();
    let lease = remote.acquire_lease();

    let plan = create_file_plan(42, "append_once.log", 100);
    // Direct execute returns Unknown even though server committed it!
    assert_eq!(
        remote.execute_remote_plan(&plan, lease),
        TxOutcome::Unknown(OperationId(42))
    );
    assert!(meta
        .lookup_dentry(BranchId(0), InodeId(1), "append_once.log")
        .unwrap()
        .is_some());

    // Client safe retry via OperationId resolves Committed without hitting AlreadyExists (INV-024)
    let resolved = remote.submit_with_idempotent_retry(&plan, lease).unwrap();
    assert!(matches!(resolved, TxOutcome::Committed { .. }));
    assert!(remote
        .idempotent_cache_hits
        .load(std::sync::atomic::Ordering::Relaxed)
        >= 1);

    // Reusing OperationId with a DIFFERENT payload digest MUST be rejected
    let bad_reuse = create_file_plan(42, "different.log", 101);
    assert!(matches!(
        remote.execute_remote_plan(&bad_reuse, lease),
        TxOutcome::Aborted(FsError::InvalidArgument(_))
    ));
}

#[test]
fn stale_lease_fencing_tx_caps_and_capability_refusal() {
    let meta = Arc::new(MemTreeWalEngine::new_volatile());

    // INV-025: requesting Durable when backend declares supports_durability=false must fail explicitly
    let no_dur_cfg = RemoteSimConfig {
        supports_durability: false,
        ..Default::default()
    };
    assert!(matches!(
        RemoteSimEngine::open_checked(Arc::clone(&meta), no_dur_cfg, DurabilityMode::Durable),
        Err(FsError::CapabilityUnsupported(_))
    ));

    let cfg = RemoteSimConfig {
        base_rtt_ms: 0,
        jitter_ms: 0,
        max_tx_ops: 4,
        lease_ttl_ms: 30,
        ..Default::default()
    };
    let remote = RemoteSimEngine::open_checked(Arc::clone(&meta), cfg, DurabilityMode::Durable).unwrap();

    let lease1 = remote.acquire_lease();
    let lease2 = remote.acquire_lease(); // fences lease1 immediately

    let p1 = create_file_plan(1, "stale.txt", 200);
    assert!(matches!(
        remote.execute_remote_plan(&p1, lease1),
        TxOutcome::Aborted(FsError::Conflict(_))
    ));
    assert_eq!(
        meta.lookup_dentry(BranchId(0), InodeId(1), "stale.txt").unwrap(),
        None
    );

    // Expired lease2 also rejected
    thread::sleep(Duration::from_millis(45));
    let p2 = create_file_plan(2, "expired.txt", 201);
    assert!(matches!(
        remote.execute_remote_plan(&p2, lease2),
        TxOutcome::Aborted(FsError::Conflict(_))
    ));

    // Oversized transaction (> max_tx_ops = 4) rejected upfront
    let lease3 = remote.acquire_lease();
    let mut big_ops = Vec::new();
    for i in 0..6u64 {
        big_ops.push(MetaOp::CreateInode {
            inode: InodeMeta::new_file(InodeId(300 + i), InodeGen(1), 0o644),
        });
    }
    let big_plan = MutationPlan::new(
        OperationId(3),
        WorkspaceId(1),
        BranchId(0),
        BranchEpoch(1),
        vec![],
        big_ops,
    );
    assert!(matches!(
        remote.execute_remote_plan(&big_plan, lease3),
        TxOutcome::Aborted(FsError::InvalidArgument(_))
    ));
}
