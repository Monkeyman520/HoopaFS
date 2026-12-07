use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BranchEpoch, BranchId, DurabilityMode, InodeGen,
    InodeId, InodeMeta, LatencyRecorder, MetaOp, MetadataEngine, MutationPlan, OperationId,
    Predicate, SnapshotId, TxOutcome, WorkspaceId,
};
use proto_meta::{
    CowTreeEngine, LogicalMvccEngine, MemKv, MemTreeWalEngine, MutableHeadEngine, RedbKv, SqliteKv,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tempfile::tempdir;

struct TierParams {
    initial_files: usize,
    point_reads: usize,
    readdir_scans: usize,
    mutations: usize,
    branch_depths: Vec<usize>,
    depth_reads: usize,
}

impl TierParams {
    fn for_tier(tier: BenchTier) -> Self {
        match tier {
            BenchTier::CiFast => Self {
                initial_files: 1_000,
                point_reads: 2_000,
                readdir_scans: 50,
                mutations: 500,
                branch_depths: vec![1, 4, 16],
                depth_reads: 500,
            },
            BenchTier::Decision => Self {
                initial_files: 10_000,
                point_reads: 20_000,
                readdir_scans: 200,
                mutations: 2_000,
                branch_depths: vec![1, 4, 16, 64],
                depth_reads: 2_000,
            },
        }
    }
}

enum EngineFactory {
    MvccMem,
    MvccRedbDur,
    MvccSqliteNorm,
    MvccSqliteFull,
    CowMem,
    CowRedbDur,
    MhMem,
    MhRedbDur,
    RouteDVol,
    RouteDWb,
    RouteDDur,
}

impl EngineFactory {
    fn build(&self, dir: &Path) -> Box<dyn MetadataEngine> {
        match self {
            Self::MvccMem => {
                Box::new(LogicalMvccEngine::new("A:MVCC-Mem", Arc::new(MemKv::new())).unwrap())
            }
            Self::MvccRedbDur => Box::new(
                LogicalMvccEngine::new(
                    "A:MVCC-redb",
                    Arc::new(RedbKv::open(&dir.join("mvcc.redb"), DurabilityMode::Durable).unwrap()),
                )
                .unwrap(),
            ),
            Self::MvccSqliteNorm => Box::new(
                LogicalMvccEngine::new(
                    "A:MVCC-SQLite-NORMAL",
                    Arc::new(
                        SqliteKv::open(&dir.join("mvcc_norm.sqlite"), DurabilityMode::Writeback)
                            .unwrap(),
                    ),
                )
                .unwrap(),
            ),
            Self::MvccSqliteFull => Box::new(
                LogicalMvccEngine::new(
                    "A:MVCC-SQLite-FULL",
                    Arc::new(
                        SqliteKv::open(&dir.join("mvcc_full.sqlite"), DurabilityMode::Durable)
                            .unwrap(),
                    ),
                )
                .unwrap(),
            ),
            Self::CowMem => {
                Box::new(CowTreeEngine::new("B:CoWTree-Mem", Arc::new(MemKv::new())).unwrap())
            }
            Self::CowRedbDur => Box::new(
                CowTreeEngine::new(
                    "B:CoWTree-redb",
                    Arc::new(RedbKv::open(&dir.join("cow.redb"), DurabilityMode::Durable).unwrap()),
                )
                .unwrap(),
            ),
            Self::MhMem => Box::new(
                MutableHeadEngine::new("C:MutableHead-Mem", Arc::new(MemKv::new())).unwrap(),
            ),
            Self::MhRedbDur => Box::new(
                MutableHeadEngine::new(
                    "C:MutableHead-redb",
                    Arc::new(RedbKv::open(&dir.join("mh.redb"), DurabilityMode::Durable).unwrap()),
                )
                .unwrap(),
            ),
            Self::RouteDVol => Box::new(MemTreeWalEngine::new_volatile()),
            Self::RouteDWb => Box::new(
                MemTreeWalEngine::open_or_recover(
                    &dir.join("routed_wb"),
                    DurabilityMode::Writeback,
                    2_000,
                )
                .unwrap(),
            ),
            Self::RouteDDur => Box::new(
                MemTreeWalEngine::open_or_recover(
                    &dir.join("routed_dur"),
                    DurabilityMode::Durable,
                    2_000,
                )
                .unwrap(),
            ),
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::MvccMem => "A:MVCC-Mem",
            Self::MvccRedbDur => "A:MVCC-redb",
            Self::MvccSqliteNorm => "A:MVCC-SQLite-NORMAL",
            Self::MvccSqliteFull => "A:MVCC-SQLite-FULL",
            Self::CowMem => "B:CoWTree-Mem",
            Self::CowRedbDur => "B:CoWTree-redb",
            Self::MhMem => "C:MutableHead-Mem",
            Self::MhRedbDur => "C:MutableHead-redb",
            Self::RouteDVol => "D:ArcTree-Volatile",
            Self::RouteDWb => "D:ArcTree+WAL-Writeback",
            Self::RouteDDur => "D:ArcTree+WAL-Durable",
        }
    }
}

fn batch_populate(engine: &dyn MetadataEngine, count: usize) -> std::time::Duration {
    let t0 = Instant::now();
    let chunk = 250usize;
    let mut op_id = 1u64;
    let mut i = 0usize;
    while i < count {
        let end = (i + chunk).min(count);
        let mut ops = Vec::with_capacity((end - i) * 2);
        for idx in i..end {
            let iid = InodeId(100 + idx as u64);
            ops.push(MetaOp::CreateInode {
                inode: InodeMeta::new_file(iid, InodeGen(1), 0o644),
            });
            ops.push(MetaOp::PutDentry {
                parent: InodeId(1),
                name: format!("file_{idx:06}"),
                target: iid,
            });
        }
        let plan = MutationPlan::new(
            OperationId(op_id),
            WorkspaceId(1),
            BranchId(0),
            BranchEpoch(1),
            vec![],
            ops,
        );
        op_id += 1;
        let out = engine.apply_plan(&plan);
        assert!(matches!(out, TxOutcome::Committed { .. }));
        i = end;
    }
    t0.elapsed()
}

fn main() {
    let args = BenchArgs::from_cli_args();
    let params = TierParams::for_tier(args.tier);
    let mut report = BenchReport::new("Stage 0A Prototype A: 4-Way Metadata Engine Comparison", &args);

    let factories = [
        EngineFactory::MvccMem,
        EngineFactory::MhMem,
        EngineFactory::CowMem,
        EngineFactory::RouteDVol,
        EngineFactory::MvccSqliteNorm,
        EngineFactory::RouteDWb,
        EngineFactory::MvccRedbDur,
        EngineFactory::MvccSqliteFull,
        EngineFactory::CowRedbDur,
        EngineFactory::MhRedbDur,
        EngineFactory::RouteDDur,
    ];

    for fac in &factories {
        let tmp = tempdir().unwrap();
        let dir = tmp.path().join("db");
        std::fs::create_dir_all(&dir).unwrap();
        let eng = fac.build(&dir);
        let dur = eng.durability_mode();
        let label = fac.label();

        // 1. Bulk populate
        let pop_dur = batch_populate(eng.as_ref(), params.initial_files);
        let bytes_after_pop = eng.bytes_written();
        let mem_bytes = eng.approx_memory_bytes();

        let mut pop_metrics = BTreeMap::new();
        pop_metrics.insert("bytes_written".into(), bytes_after_pop as f64);
        pop_metrics.insert(
            "mem_bytes_per_inode".into(),
            mem_bytes as f64 / params.initial_files.max(1) as f64,
        );
        let mut pop_rec = LatencyRecorder::with_capacity(1);
        pop_rec.record(pop_dur);
        let mut pop_stats = pop_rec.finish_with_elapsed(pop_dur);
        pop_stats.count = params.initial_files;
        pop_stats.ops_per_sec = params.initial_files as f64 / pop_dur.as_secs_f64().max(1e-9);
        report.push(BenchRecord {
            prototype: "proto-a".into(),
            engine_or_variant: label.into(),
            workload: "populate_files".into(),
            durability: dur,
            stats: pop_stats,
            metrics: pop_metrics,
        });

        // 2. Point lookups (depth 1)
        let mut rng = ChaCha8Rng::seed_from_u64(args.seed);
        let mut rec = LatencyRecorder::with_capacity(params.point_reads);
        for _ in 0..params.point_reads {
            let idx = rng.gen_range(0..params.initial_files);
            let name = format!("file_{idx:06}");
            let t0 = Instant::now();
            let got = eng.lookup_dentry(BranchId(0), InodeId(1), &name).unwrap();
            rec.record(t0.elapsed());
            assert!(got.is_some());
        }
        report.push(BenchRecord {
            prototype: "proto-a".into(),
            engine_or_variant: label.into(),
            workload: "point_lookup_depth1".into(),
            durability: dur,
            stats: rec.finish(),
            metrics: BTreeMap::new(),
        });

        // 3. Readdir range scan
        let mut rd_rec = LatencyRecorder::with_capacity(params.readdir_scans);
        for _ in 0..params.readdir_scans {
            let t0 = Instant::now();
            let p = eng.readdir(BranchId(0), InodeId(1), None, 200).unwrap();
            rd_rec.record(t0.elapsed());
            assert_eq!(p.entries.len(), 200.min(params.initial_files));
        }
        report.push(BenchRecord {
            prototype: "proto-a".into(),
            engine_or_variant: label.into(),
            workload: "readdir_200".into(),
            durability: dur,
            stats: rd_rec.finish(),
            metrics: BTreeMap::new(),
        });

        // 4. Individual mutations (create + unlink + rename mix)
        let mut mut_rec = LatencyRecorder::with_capacity(params.mutations);
        let bytes_before_mut = eng.bytes_written();
        for m in 0..params.mutations {
            let iid = InodeId(1_000_000 + m as u64);
            let fname = format!("mut_{m:06}");
            let plan = MutationPlan::new(
                OperationId(10_000 + m as u64),
                WorkspaceId(1),
                BranchId(0),
                BranchEpoch(1),
                vec![Predicate::NotExists {
                    parent: InodeId(1),
                    name: fname.clone(),
                }],
                vec![
                    MetaOp::CreateInode {
                        inode: InodeMeta::new_file(iid, InodeGen(1), 0o644),
                    },
                    MetaOp::PutDentry {
                        parent: InodeId(1),
                        name: fname,
                        target: iid,
                    },
                ],
            );
            let t0 = Instant::now();
            let out = eng.apply_plan(&plan);
            mut_rec.record(t0.elapsed());
            assert!(matches!(out, TxOutcome::Committed { .. }));
        }
        let mut mut_metrics = BTreeMap::new();
        let delta_bytes = eng.bytes_written().saturating_sub(bytes_before_mut);
        mut_metrics.insert(
            "bytes_per_create_tx".into(),
            delta_bytes as f64 / params.mutations.max(1) as f64,
        );
        report.push(BenchRecord {
            prototype: "proto-a".into(),
            engine_or_variant: label.into(),
            workload: "single_create_tx".into(),
            durability: dur,
            stats: mut_rec.finish(),
            metrics: mut_metrics,
        });

        // 5. Branch depth scaling (1 -> 4 -> 16 -> 64)
        let mut cur_branch = BranchId(0);
        let mut snap_seq = 1u64;
        let mut branch_seq = 1u64;
        let mut depth1_ops = 1.0f64;
        let max_depth = *params.branch_depths.last().unwrap();
        let mut snap_lat_rec = LatencyRecorder::with_capacity(max_depth);

        for depth in 1..=max_depth {
            if depth > 1 {
                let sid = SnapshotId(snap_seq);
                snap_seq += 1;
                let t0 = Instant::now();
                eng.create_snapshot(cur_branch, sid).unwrap();
                snap_lat_rec.record(t0.elapsed());
                let nb = BranchId(branch_seq);
                branch_seq += 1;
                eng.create_branch_from_snapshot(sid, nb).unwrap();
                // Apply one small localized edit at this depth.
                let plan = MutationPlan::new(
                    OperationId(100_000 + depth as u64),
                    WorkspaceId(1),
                    nb,
                    BranchEpoch(1),
                    vec![],
                    vec![MetaOp::PutDentry {
                        parent: InodeId(1),
                        name: format!("layer_{depth}"),
                        target: InodeId(100),
                    }],
                );
                eng.apply_plan(&plan);
                cur_branch = nb;
            }
            if params.branch_depths.contains(&depth) {
                let mut d_rec = LatencyRecorder::with_capacity(params.depth_reads);
                for _ in 0..params.depth_reads {
                    let idx = rng.gen_range(0..params.initial_files);
                    let name = format!("file_{idx:06}");
                    let t0 = Instant::now();
                    let got = eng.lookup_dentry(cur_branch, InodeId(1), &name).unwrap();
                    d_rec.record(t0.elapsed());
                    assert!(got.is_some());
                }
                let stats = d_rec.finish();
                if depth == 1 {
                    depth1_ops = stats.ops_per_sec.max(1.0);
                }
                let mut dm = BTreeMap::new();
                dm.insert("read_amp_vs_depth1".into(), depth1_ops / stats.ops_per_sec.max(1.0));
                report.push(BenchRecord {
                    prototype: "proto-a".into(),
                    engine_or_variant: label.into(),
                    workload: format!("point_lookup_depth{depth}"),
                    durability: dur,
                    stats,
                    metrics: dm,
                });
            }
        }
        report.push(BenchRecord {
            prototype: "proto-a".into(),
            engine_or_variant: label.into(),
            workload: "snapshot_create".into(),
            durability: dur,
            stats: snap_lat_rec.finish(),
            metrics: BTreeMap::new(),
        });

        // 6. Recovery / WAL replay time for Route D persistent variants
        drop(eng);
        if matches!(fac, EngineFactory::RouteDWb | EngineFactory::RouteDDur) {
            let sub = if matches!(fac, EngineFactory::RouteDWb) {
                dir.join("routed_wb")
            } else {
                dir.join("routed_dur")
            };
            let t0 = Instant::now();
            let rec_eng = MemTreeWalEngine::open_or_recover(&sub, dur, 2_000).unwrap();
            let el = t0.elapsed();
            assert!(rec_eng.lookup_dentry(BranchId(0), InodeId(1), "file_000001").unwrap().is_some());
            drop(rec_eng);
            let mut rrec = LatencyRecorder::with_capacity(1);
            rrec.record(el);
            report.push(BenchRecord {
                prototype: "proto-a".into(),
                engine_or_variant: label.into(),
                workload: "wal_recovery_reopen".into(),
                durability: dur,
                stats: rrec.finish_with_elapsed(el),
                metrics: BTreeMap::new(),
            });
        }
    }

    let base = Path::new(&args.out_dir).join(format!("proto-a-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype A reports:\n  JSON: {jp}\n  MD:   {mp}");
}
