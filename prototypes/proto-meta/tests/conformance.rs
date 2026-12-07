use proptest::prelude::*;
use proto_common::{
    BranchEpoch, BranchId, DurabilityMode, FsError, InodeGen, InodeId, InodeMeta, MetaOp,
    MetadataEngine, MutationPlan, OperationId, Predicate, SnapshotId, TxOutcome, WorkspaceId,
};
use proto_meta::{
    CowTreeEngine, LogicalMvccEngine, MemKv, MemTreeWalEngine, MutableHeadEngine, RedbKv, SqliteKv,
};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use tempfile::tempdir;

fn make_all_engines(tmp: &std::path::Path) -> Vec<Box<dyn MetadataEngine>> {
    vec![
        Box::new(
            LogicalMvccEngine::new("route-a-mvcc-memory", Arc::new(MemKv::new())).unwrap(),
        ),
        Box::new(
            LogicalMvccEngine::new(
                "route-a-mvcc-redb-durable",
                Arc::new(RedbKv::open(&tmp.join("a_redb.redb"), DurabilityMode::Durable).unwrap()),
            )
            .unwrap(),
        ),
        Box::new(
            LogicalMvccEngine::new(
                "route-a-mvcc-sqlite-normal",
                Arc::new(
                    SqliteKv::open(&tmp.join("a_sql_norm.sqlite"), DurabilityMode::Writeback)
                        .unwrap(),
                ),
            )
            .unwrap(),
        ),
        Box::new(
            LogicalMvccEngine::new(
                "route-a-mvcc-sqlite-full",
                Arc::new(
                    SqliteKv::open(&tmp.join("a_sql_full.sqlite"), DurabilityMode::Durable)
                        .unwrap(),
                ),
            )
            .unwrap(),
        ),
        Box::new(CowTreeEngine::new("route-b-cow-memory", Arc::new(MemKv::new())).unwrap()),
        Box::new(
            CowTreeEngine::new(
                "route-b-cow-redb-durable",
                Arc::new(RedbKv::open(&tmp.join("b_redb.redb"), DurabilityMode::Durable).unwrap()),
            )
            .unwrap(),
        ),
        Box::new(
            MutableHeadEngine::new("route-c-mutable-head-memory", Arc::new(MemKv::new())).unwrap(),
        ),
        Box::new(
            MutableHeadEngine::new(
                "route-c-mutable-head-redb-durable",
                Arc::new(RedbKv::open(&tmp.join("c_redb.redb"), DurabilityMode::Durable).unwrap()),
            )
            .unwrap(),
        ),
        Box::new(MemTreeWalEngine::new_volatile()),
        Box::new(
            MemTreeWalEngine::open_or_recover(&tmp.join("d_wal_wb"), DurabilityMode::Writeback, 64)
                .unwrap(),
        ),
        Box::new(
            MemTreeWalEngine::open_or_recover(&tmp.join("d_wal_dur"), DurabilityMode::Durable, 64)
                .unwrap(),
        ),
    ]
}

fn create_file_plan(
    op_id: u64,
    branch: BranchId,
    epoch: BranchEpoch,
    parent: InodeId,
    name: &str,
    inode_id: InodeId,
) -> MutationPlan {
    MutationPlan::new(
        OperationId(op_id),
        WorkspaceId(1),
        branch,
        epoch,
        vec![Predicate::NotExists {
            parent,
            name: name.to_string(),
        }],
        vec![
            MetaOp::CreateInode {
                inode: InodeMeta::new_file(inode_id, InodeGen(1), 0o644),
            },
            MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: inode_id,
            },
        ],
    )
}

fn create_dir_plan(
    op_id: u64,
    branch: BranchId,
    epoch: BranchEpoch,
    parent: InodeId,
    name: &str,
    inode_id: InodeId,
) -> MutationPlan {
    MutationPlan::new(
        OperationId(op_id),
        WorkspaceId(1),
        branch,
        epoch,
        vec![Predicate::NotExists {
            parent,
            name: name.to_string(),
        }],
        vec![
            MetaOp::CreateInode {
                inode: InodeMeta::new_dir(inode_id, InodeGen(1), 0o755),
            },
            MetaOp::PutDentry {
                parent,
                name: name.to_string(),
                target: inode_id,
            },
        ],
    )
}

#[test]
fn all_four_routes_satisfy_core_invariants() {
    let tmp = tempdir().unwrap();
    let engines = make_all_engines(tmp.path());

    for engine in &engines {
        let name = engine.engine_name();
        let b0 = BranchId(0);
        let root = engine.root_inode_id();

        // Create dir /src and file /src/main.rs
        let res = engine.apply_plan(&create_dir_plan(1, b0, BranchEpoch(1), root, "src", InodeId(10)));
        assert!(matches!(res, TxOutcome::Committed { .. }), "{name}: {res:?}");

        let res = engine.apply_plan(&create_file_plan(
            2,
            b0,
            BranchEpoch(1),
            InodeId(10),
            "main.rs",
            InodeId(11),
        ));
        assert!(matches!(res, TxOutcome::Committed { .. }), "{name}");

        // INV-002: duplicate name rejected without partial state (INV-004)
        let dup = engine.apply_plan(&create_file_plan(
            3,
            b0,
            BranchEpoch(1),
            InodeId(10),
            "main.rs",
            InodeId(12),
        ));
        assert_eq!(dup, TxOutcome::Aborted(FsError::AlreadyExists), "{name}");
        assert!(engine.get_inode(b0, InodeId(12)).unwrap().is_none(), "{name}");

        // Non-empty rmdir fails (INV-004)
        let rmdir_nonempty = engine.apply_plan(&MutationPlan::new(
            OperationId(4),
            WorkspaceId(1),
            b0,
            BranchEpoch(1),
            vec![Predicate::DirEmpty { dir: InodeId(10) }],
            vec![
                MetaOp::RemoveDentry {
                    parent: root,
                    name: "src".into(),
                },
                MetaOp::DeleteInode { id: InodeId(10) },
            ],
        ));
        assert_eq!(rmdir_nonempty, TxOutcome::Aborted(FsError::NotEmpty), "{name}");

        // Rename cycle prevention: cannot move /src into /src/sub
        engine
            .apply_plan(&create_dir_plan(
                5,
                b0,
                BranchEpoch(1),
                InodeId(10),
                "sub",
                InodeId(13),
            ));
        let cycle = engine.apply_plan(&MutationPlan::new(
            OperationId(6),
            WorkspaceId(1),
            b0,
            BranchEpoch(1),
            vec![],
            vec![MetaOp::Rename {
                src_parent: root,
                src_name: "src".into(),
                dst_parent: InodeId(13),
                dst_name: "loop".into(),
                overwrite: false,
            }],
        ));
        assert_eq!(cycle, TxOutcome::Aborted(FsError::RenameCycle), "{name}");

        // Snapshot immutability (INV-005, INV-019) & Branch isolation (INV-006)
        let snap1 = SnapshotId(100);
        engine.create_snapshot(b0, snap1).unwrap();

        let b1 = BranchId(1);
        engine.create_branch_from_snapshot(snap1, b1).unwrap();

        // Mutate b0 after snapshot: delete /src/main.rs and add /new.txt
        let mut_b0 = engine.apply_plan(&MutationPlan::new(
            OperationId(7),
            WorkspaceId(1),
            b0,
            BranchEpoch(1),
            vec![],
            vec![
                MetaOp::RemoveDentry {
                    parent: InodeId(10),
                    name: "main.rs".into(),
                },
                MetaOp::DeleteInode { id: InodeId(11) },
                MetaOp::CreateInode {
                    inode: InodeMeta::new_file(InodeId(14), InodeGen(1), 0o644),
                },
                MetaOp::PutDentry {
                    parent: root,
                    name: "new.txt".into(),
                    target: InodeId(14),
                },
            ],
        ));
        assert!(matches!(mut_b0, TxOutcome::Committed { .. }), "{name}");

        // Snapshot still sees main.rs and does NOT see new.txt
        assert_eq!(
            engine.lookup_snapshot_dentry(snap1, InodeId(10), "main.rs").unwrap(),
            Some(InodeId(11)),
            "{name}"
        );
        assert_eq!(
            engine.lookup_snapshot_dentry(snap1, root, "new.txt").unwrap(),
            None,
            "{name}"
        );

        // b1 still sees main.rs, does NOT see new.txt, and its own writes do not leak to b0
        assert_eq!(
            engine.lookup_dentry(b1, InodeId(10), "main.rs").unwrap(),
            Some(InodeId(11)),
            "{name}"
        );
        assert_eq!(engine.lookup_dentry(b1, root, "new.txt").unwrap(), None, "{name}");

        let b1_res = engine.apply_plan(&create_file_plan(
            8,
            b1,
            BranchEpoch(1),
            root,
            "b1_only.txt",
            InodeId(15),
        ));
        assert!(matches!(b1_res, TxOutcome::Committed { .. }), "{name}");
        assert_eq!(engine.lookup_dentry(b0, root, "b1_only.txt").unwrap(), None, "{name}");

        // Stable readdir pagination
        for idx in 0..5u64 {
            let r = engine.apply_plan(&create_file_plan(
                20 + idx,
                b1,
                BranchEpoch(1),
                root,
                &format!("f_{idx:02}"),
                InodeId(30 + idx),
            ));
            assert!(matches!(r, TxOutcome::Committed { .. }), "{name}");
        }
        let p1 = engine.readdir(b1, root, None, 3).unwrap();
        assert_eq!(p1.entries.len(), 3, "{name}");
        assert!(p1.next_cookie.is_some(), "{name}");
        let p2 = engine.readdir(b1, root, p1.next_cookie.as_ref(), 10).unwrap();
        let all_names: Vec<String> = p1
            .entries
            .into_iter()
            .chain(p2.entries.into_iter())
            .map(|d| d.name)
            .collect();
        assert!(all_names.contains(&"b1_only.txt".to_string()), "{name}");
        assert!(all_names.contains(&"f_04".to_string()), "{name}");
        // Every dentry points to a valid inode (INV-001)
        for dname in &all_names {
            let tid = engine.lookup_dentry(b1, root, dname).unwrap().unwrap();
            assert!(engine.get_inode(b1, tid).unwrap().is_some(), "{name}: {dname}");
        }
    }

    drop(engines);
}

#[test]
fn route_d_wal_and_checkpoint_survive_truncated_tail_crash() {
    let tmp = tempdir().unwrap();
    let wal_dir = tmp.path().join("route_d_crash");

    {
        let eng = MemTreeWalEngine::open_or_recover(&wal_dir, DurabilityMode::Durable, 3).unwrap();
        for i in 1..=5u64 {
            let res = eng.apply_plan(&create_file_plan(
                i,
                BranchId(0),
                BranchEpoch(1),
                InodeId(1),
                &format!("file_{i}"),
                InodeId(100 + i),
            ));
            assert!(matches!(res, TxOutcome::Committed { .. }));
        }
        eng.create_snapshot(BranchId(0), SnapshotId(1)).unwrap();
    }

    // Append garbage truncated frame to simulate torn crash write on WAL tail.
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(wal_dir.join("wal.log"))
            .unwrap();
        f.write_all(b"HWAL\x20\x00\x00\x00\xDE\xAD\xBE\xEFpartial-garbage")
            .unwrap();
        f.sync_all().unwrap();
    }

    let recovered = MemTreeWalEngine::open_or_recover(&wal_dir, DurabilityMode::Durable, 3).unwrap();
    for i in 1..=5u64 {
        assert_eq!(
            recovered
                .lookup_dentry(BranchId(0), InodeId(1), &format!("file_{i}"))
                .unwrap(),
            Some(InodeId(100 + i))
        );
    }
    assert_eq!(
        recovered
            .lookup_snapshot_dentry(SnapshotId(1), InodeId(1), "file_5")
            .unwrap(),
        Some(InodeId(105))
    );
}

#[derive(Debug, Clone)]
enum ModelOp {
    Create(u8),
    Delete(u8),
    Snapshot(u8),
}

fn arb_ops() -> impl Strategy<Value = Vec<ModelOp>> {
    prop::collection::vec(
        prop_oneof![
            (0u8..12).prop_map(ModelOp::Create),
            (0u8..12).prop_map(ModelOp::Delete),
            (1u8..5).prop_map(ModelOp::Snapshot),
        ],
        1..35,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn four_routes_match_reference_model(ops in arb_ops()) {
        let _tmp = tempdir().unwrap();
        let engines: Vec<Box<dyn MetadataEngine>> = vec![
            Box::new(LogicalMvccEngine::new("mvcc", Arc::new(MemKv::new())).unwrap()),
            Box::new(CowTreeEngine::new("cow", Arc::new(MemKv::new())).unwrap()),
            Box::new(MutableHeadEngine::new("mh", Arc::new(MemKv::new())).unwrap()),
            Box::new(MemTreeWalEngine::new_volatile()),
        ];

        let mut model_live: BTreeMap<String, u64> = BTreeMap::new();
        let mut model_snaps: BTreeMap<u8, BTreeMap<String, u64>> = BTreeMap::new();
        let mut next_id = 10u64;
        let mut op_seq = 1u64;

        for mop in ops {
            match mop {
                ModelOp::Create(k) => {
                    let fname = format!("k_{k}");
                    let iid = InodeId(next_id);
                    next_id += 1;
                    let plan = create_file_plan(op_seq, BranchId(0), BranchEpoch(1), InodeId(1), &fname, iid);
                    op_seq += 1;
                    let expected_ok = !model_live.contains_key(&fname);
                    if expected_ok {
                        model_live.insert(fname.clone(), iid.0);
                    }
                    for eng in &engines {
                        let out = eng.apply_plan(&plan);
                        if expected_ok {
                            prop_assert!(matches!(out, TxOutcome::Committed { .. }), "{}: {:?}", eng.engine_name(), out);
                        } else {
                            prop_assert_eq!(out, TxOutcome::Aborted(FsError::AlreadyExists));
                        }
                    }
                }
                ModelOp::Delete(k) => {
                    let fname = format!("k_{k}");
                    if let Some(id) = model_live.remove(&fname) {
                        let plan = MutationPlan::new(
                            OperationId(op_seq),
                            WorkspaceId(1),
                            BranchId(0),
                            BranchEpoch(1),
                            vec![],
                            vec![
                                MetaOp::RemoveDentry { parent: InodeId(1), name: fname },
                                MetaOp::DeleteInode { id: InodeId(id) },
                            ],
                        );
                        op_seq += 1;
                        for eng in &engines {
                            let out = eng.apply_plan(&plan);
                            let ok = matches!(out, TxOutcome::Committed { .. });
                            prop_assert!(ok, "delete failed: {:?}", out);
                        }
                    }
                }
                ModelOp::Snapshot(sid) => {
                    let snap_id = SnapshotId(sid as u64);
                    if !model_snaps.contains_key(&sid) {
                        model_snaps.insert(sid, model_live.clone());
                        for eng in &engines {
                            eng.create_snapshot(BranchId(0), snap_id).unwrap();
                        }
                    }
                }
            }
        }

        // Verify final active view and all immutable snapshots across all 4 routes
        for eng in &engines {
            let page = eng.readdir(BranchId(0), InodeId(1), None, 1000).unwrap();
            let got: BTreeMap<String, u64> = page.entries.into_iter().map(|d| (d.name, d.inode_id.0)).collect();
            prop_assert_eq!(&got, &model_live, "active mismatch on {}", eng.engine_name());
            for (sid, exp_map) in &model_snaps {
                let s_entries = eng.readdir_snapshot(SnapshotId(*sid as u64), InodeId(1)).unwrap();
                let s_got: BTreeMap<String, u64> = s_entries.into_iter().map(|d| (d.name, d.inode_id.0)).collect();
                prop_assert_eq!(&s_got, exp_map, "snapshot mismatch on {}", eng.engine_name());
            }
        }
        drop(engines);
    }
}
