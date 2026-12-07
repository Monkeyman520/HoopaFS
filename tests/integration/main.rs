use fs_core::{
    BatchOp, CapabilitySet, CoreConfig, DurabilityMode, FilesystemProfile, FsError, HoopaCore,
    LayoutConfig, PACK_SEGMENT_SIZE_MIN, PoolId, PoolReservesConfig,
    PortabilityProfile, QuotaConfig, ROOT_INODE_ID, SessionId, VolumeId, WorkspaceId,
};
use fs_storage::{
    MetadataBackendKind, PackConfig, PackSegmentStore, PoolOpenOptions, RouteDMetadataStore,
    StorageBackendKind, open_pool,
};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::tempdir;

#[derive(Debug, Clone)]
enum ModelOp {
    WriteFile { idx: u8, data: Vec<u8> },
    Unlink { idx: u8 },
    Rename { src: u8, dst: u8 },
    ApplyBatch { a: u8, b: u8, data_a: Vec<u8>, fail: bool },
    EphemeralAndRollback { idx: u8, bad: Vec<u8> },
    RunGc,
}

fn op_strategy() -> impl Strategy<Value = ModelOp> {
    prop_oneof![
        (0..6u8, prop::collection::vec(any::<u8>(), 0..256))
            .prop_map(|(idx, data)| ModelOp::WriteFile { idx, data }),
        (0..6u8).prop_map(|idx| ModelOp::Unlink { idx }),
        (0..6u8, 0..6u8).prop_map(|(src, dst)| ModelOp::Rename { src, dst }),
        (
            0..6u8,
            0..6u8,
            prop::collection::vec(any::<u8>(), 1..64),
            any::<bool>()
        )
            .prop_map(|(a, b, data_a, fail)| ModelOp::ApplyBatch {
                a,
                b,
                data_a,
                fail
            }),
        (0..6u8, prop::collection::vec(any::<u8>(), 1..64))
            .prop_map(|(idx, bad)| ModelOp::EphemeralAndRollback { idx, bad }),
        Just(ModelOp::RunGc),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn proptest_state_machine_matches_oracle_and_invariants(ops in prop::collection::vec(op_strategy(), 1..30)) {
        let dir = tempdir().unwrap();
        let meta = Arc::new(RouteDMetadataStore::open_dir(
            &dir.path().join("meta"),
            PoolId(1),
            DurabilityMode::Writeback,
            16,
        ).unwrap());
        let pack = Arc::new(PackSegmentStore::open_dir(
            &dir.path().join("pack"),
            PackConfig {
                segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
                durability: DurabilityMode::Writeback,
                reserves: PoolReservesConfig::default(),
            },
        ).unwrap());
        let core = HoopaCore::new(
            meta.clone(),
            pack,
            CoreConfig {
                profile: FilesystemProfile::HighThroughputData,
                durability: DurabilityMode::Writeback,
                layout: LayoutConfig { inline_threshold: 64, ..Default::default() },
                ..Default::default()
            },
        ).unwrap();

        let (br, _) = core.init_volume(VolumeId(1), 0o755).unwrap();
        let ws = core.open_workspace(
            WorkspaceId(1),
            VolumeId(1),
            br,
            ROOT_INODE_ID,
            PortabilityProfile::Native,
            CapabilitySet::read_write(),
            QuotaConfig::default(),
            false,
        );
        let sess = core.new_session(SessionId(1), ws.id, "proptest");

        let mut oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut tick = 10u64;

        for op in ops {
            tick += 1;
            match op {
                ModelOp::WriteFile { idx, data } => {
                    let path = format!("/f_{idx}.dat");
                    core.fs().write_file(&ws, &sess, &path, &data, tick).unwrap();
                    oracle.insert(path, data);
                }
                ModelOp::Unlink { idx } => {
                    let path = format!("/f_{idx}.dat");
                    let res = core.fs().unlink(&ws, &sess, &path);
                    if oracle.remove(&path).is_some() {
                        prop_assert!(res.is_ok());
                    } else {
                        prop_assert_eq!(res.unwrap_err(), FsError::NotFound);
                    }
                }
                ModelOp::Rename { src, dst } => {
                    let s = format!("/f_{src}.dat");
                    let d = format!("/f_{dst}.dat");
                    let res = core.fs().rename(&ws, &sess, &s, &d);
                    if let Some(val) = oracle.get(&s).cloned() {
                        prop_assert!(res.is_ok());
                        if s != d {
                            oracle.remove(&s);
                            oracle.insert(d, val);
                        }
                    } else {
                        prop_assert_eq!(res.unwrap_err(), FsError::NotFound);
                    }
                }
                ModelOp::ApplyBatch { a, b, data_a, fail } => {
                    let pa = format!("/f_{a}.dat");
                    let pb = format!("/f_{b}.dat");
                    let mut batch = vec![
                        BatchOp::WriteFile { path: pa.clone(), data: data_a.clone() },
                        BatchOp::WriteFile { path: pb.clone(), data: b"batch_b".to_vec() },
                    ];
                    if fail {
                        batch.push(BatchOp::Unlink { path: "/nonexistent_for_rollback".into() });
                    }
                    let res = core.fs().apply_batch(&ws, &sess, batch, tick);
                    if fail {
                        prop_assert!(res.is_err());
                    } else {
                        prop_assert!(res.is_ok());
                        oracle.insert(pa, data_a);
                        oracle.insert(pb, b"batch_b".to_vec());
                    }
                }
                ModelOp::EphemeralAndRollback { idx, bad } => {
                    let ckpt = core.ver().create_ephemeral_checkpoint(br, tick).unwrap();
                    let p = format!("/f_{idx}.dat");
                    core.fs().write_file(&ws, &sess, &p, &bad, tick + 1).unwrap();
                    core.ver().rollback_ephemeral_checkpoint(ckpt).unwrap();
                    core.ver().drop_ephemeral_checkpoint(ckpt).unwrap();
                }
                ModelOp::RunGc => {
                    let _ = core.gc().run_gc(None, &[]).unwrap();
                }
            }
        }

        // Verify full state equivalence against oracle & scrub cleanliness
        for (path, expected) in &oracle {
            let got = core.fs().read_file(&ws, &sess, path).unwrap();
            prop_assert_eq!(got.as_ref(), expected.as_slice());
        }
        let listing = core.fs().readdir(&ws, &sess, "/", None, 1000).unwrap();
        prop_assert_eq!(listing.entries.len(), oracle.len());
        prop_assert!(core.scrub().run_scrub(None).unwrap().is_clean());
    }
}

#[test]
fn cow_dual_track_quota_isolates_shared_block_deletions() {
    let dir = tempdir().unwrap();
    let core = open_pool(
        StorageBackendKind::Pack {
            path: dir.path().join("cow_quota"),
            meta_kind: MetadataBackendKind::RouteD {
                checkpoint_every: 32,
            },
            segment_size_bytes: PACK_SEGMENT_SIZE_MIN,
        },
        PoolOpenOptions {
            pool_id: PoolId(1),
            profile: FilesystemProfile::DurableStorage,
            durability: DurabilityMode::Durable,
            reserves: PoolReservesConfig::default(),
            layout: LayoutConfig {
                inline_threshold: 64,
                ..Default::default()
            },
            l1_cache_bytes: 1024 * 1024,
        },
    )
    .unwrap();

    let vol = VolumeId(1);
    let (main_br, _) = core.init_volume(vol, 0o755).unwrap();
    let ws1 = core.open_workspace(
        WorkspaceId(1),
        vol,
        main_br,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s1 = core.new_session(SessionId(1), ws1.id, "ws1");
    core.fs()
        .write_file(&ws1, &s1, "/shared.bin", &vec![0x11u8; 2048], 1)
        .unwrap();
    assert_eq!(core.quota().usage(ws1.id).exclusive_write_bytes, 2048);

    let snap = core
        .ver()
        .create_snapshot(vol, main_br, "base".into(), true, 2)
        .unwrap();
    let b2 = core
        .ver()
        .clone_from_snapshot(vol, snap.id, "agent2".into(), 3)
        .unwrap();
    let ws2 = core.open_workspace(
        WorkspaceId(2),
        vol,
        b2.id,
        ROOT_INODE_ID,
        PortabilityProfile::Native,
        CapabilitySet::read_write(),
        QuotaConfig::default(),
        false,
    );
    let s2 = core.new_session(SessionId(2), ws2.id, "ws2");

    // Branch 2 writes its own exclusive file (1024 B) and deletes inherited shared file
    core.fs()
        .write_file(&ws2, &s2, "/own.bin", &vec![0x22u8; 1024], 4)
        .unwrap();
    core.fs().unlink(&ws2, &s2, "/shared.bin").unwrap();

    // Deleting shared CoW file in ws2 MUST NOT distort ws1's or ws2's Exclusive Write Budget (ADR-0005)
    assert_eq!(core.quota().usage(ws1.id).exclusive_write_bytes, 2048);
    assert_eq!(core.quota().usage(ws2.id).exclusive_write_bytes, 1024);

    // Running GC retains /shared.bin because ws1 + snapshot still reference it
    let rep = core.gc().run_gc(None, &[]).unwrap();
    assert_eq!(rep.deleted, 0);
    assert_eq!(core.quota().usage(ws1.id).exclusive_write_bytes, 2048);
    assert_eq!(core.quota().usage(ws2.id).exclusive_write_bytes, 1024);
}
