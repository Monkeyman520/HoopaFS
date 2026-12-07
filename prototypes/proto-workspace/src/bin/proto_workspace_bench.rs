use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BranchEpoch, BranchId, DurabilityMode, InodeGen,
    InodeId, InodeMeta, LatencyRecorder, MetaOp, MetadataEngine, MutationPlan, OperationId,
    SnapshotId, TxOutcome, WorkspaceId,
};
use proto_meta::MemTreeWalEngine;
use proto_txg::TxgEngine;
use proto_workspace::{BatchOp, QuotaConfig, WorkspaceManager};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tempfile::tempdir;

fn main() {
    let args = BenchArgs::from_cli_args();
    let mut report = BenchReport::new(
        "Stage 0B Prototype D: Lazy Fork, Ephemeral Turn Checkpoint & apply_batch",
        &args,
    );

    let agent_count = match args.tier {
        BenchTier::CiFast => 200usize,
        BenchTier::Decision => 1_000usize,
    };

    for dur in [DurabilityMode::Volatile, DurabilityMode::Writeback] {
        let tmp = tempdir().unwrap();
        let meta = match dur {
            DurabilityMode::Volatile => Arc::new(MemTreeWalEngine::new_volatile()),
            _ => Arc::new(
                MemTreeWalEngine::open_or_recover(tmp.path(), dur, 50_000).unwrap(),
            ),
        };

        // Seed 500 base files into branch 0 snapshot
        let mut ops = Vec::with_capacity(1000);
        for i in 0..500u64 {
            let iid = InodeId(10_000 + i);
            ops.push(MetaOp::CreateInode {
                inode: InodeMeta::new_file(iid, InodeGen(1), 0o644),
            });
            ops.push(MetaOp::PutDentry {
                parent: InodeId(1),
                name: format!("base_{i:04}.rs"),
                target: iid,
            });
        }
        let seed_plan = MutationPlan::new(
            OperationId(1),
            WorkspaceId(0),
            BranchId(0),
            BranchEpoch(1),
            vec![],
            ops,
        );
        assert!(matches!(meta.apply_plan(&seed_plan), TxOutcome::Committed { .. }));
        meta.create_snapshot(BranchId(0), SnapshotId(1)).unwrap();

        let txg = Arc::new(TxgEngine::new(Arc::clone(&meta), 128, 64));
        let mgr = WorkspaceManager::new(Arc::clone(&meta), Arc::clone(&txg), 64);

        let mem_before = meta.approx_memory_bytes();
        let mut fork_rec = LatencyRecorder::with_capacity(agent_count);
        let mut batch_rec = LatencyRecorder::with_capacity(agent_count);
        let mut ckpt_rec = LatencyRecorder::with_capacity(agent_count);
        let mut rb_rec = LatencyRecorder::with_capacity(agent_count);
        let mut commit_rec = LatencyRecorder::with_capacity(agent_count / 2);
        let mut discard_rec = LatencyRecorder::with_capacity(agent_count / 2);

        let mut ws_ids = Vec::with_capacity(agent_count);
        let mut ckpts = Vec::with_capacity(agent_count);

        for i in 0..agent_count {
            let t0 = Instant::now();
            let ws = mgr
                .fork_workspace(SnapshotId(1), true, QuotaConfig::default())
                .unwrap();
            fork_rec.record(t0.elapsed());
            ws_ids.push(ws);

            let t1 = Instant::now();
            let cp = mgr.create_ephemeral_checkpoint(ws).unwrap();
            ckpt_rec.record(t1.elapsed());
            ckpts.push(cp);

            let t2 = Instant::now();
            mgr.apply_batch(
                ws,
                vec![
                    BatchOp::CreateFile {
                        name: format!("agent_out_{i}.rs"),
                        data: vec![0x61u8; 512],
                    },
                    BatchOp::CreateFile {
                        name: format!("agent_log_{i}.txt"),
                        data: vec![0x62u8; 256],
                    },
                ],
            )
            .unwrap();
            batch_rec.record(t2.elapsed());

            let t3 = Instant::now();
            mgr.rollback_to_ephemeral_checkpoint(ws, cp).unwrap();
            rb_rec.record(t3.elapsed());
        }

        for (i, &ws) in ws_ids.iter().enumerate() {
            if i % 2 == 0 {
                let t0 = Instant::now();
                mgr.commit_ephemeral(ws, SnapshotId(5000 + i as u64)).unwrap();
                commit_rec.record(t0.elapsed());
            } else {
                let t0 = Instant::now();
                mgr.discard_ephemeral(ws).unwrap();
                discard_rec.record(t0.elapsed());
            }
        }

        let mem_after = meta.approx_memory_bytes();
        let mut fork_metrics = BTreeMap::new();
        fork_metrics.insert(
            "mem_bytes_per_workspace".into(),
            (mem_after.saturating_sub(mem_before)) as f64 / agent_count.max(1) as f64,
        );

        let label = format!("WorkspaceMgr-RouteD-{dur}");
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label.clone(),
            workload: format!("fork_{agent_count}_agents"),
            durability: dur,
            stats: fork_rec.finish(),
            metrics: fork_metrics,
        });
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label.clone(),
            workload: "apply_batch_2_files".into(),
            durability: dur,
            stats: batch_rec.finish(),
            metrics: BTreeMap::new(),
        });
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label.clone(),
            workload: "ephemeral_checkpoint_create".into(),
            durability: dur,
            stats: ckpt_rec.finish(),
            metrics: BTreeMap::new(),
        });
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label.clone(),
            workload: "ephemeral_checkpoint_rollback".into(),
            durability: dur,
            stats: rb_rec.finish(),
            metrics: BTreeMap::new(),
        });
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label.clone(),
            workload: "ephemeral_commit_snapshot".into(),
            durability: dur,
            stats: commit_rec.finish(),
            metrics: BTreeMap::new(),
        });
        report.push(BenchRecord {
            prototype: "proto-d".into(),
            engine_or_variant: label,
            workload: "ephemeral_discard".into(),
            durability: dur,
            stats: discard_rec.finish(),
            metrics: BTreeMap::new(),
        });

        drop(txg);
    }

    let base = Path::new(&args.out_dir).join(format!("proto-d-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype D reports:\n  JSON: {jp}\n  MD:   {mp}");
}
