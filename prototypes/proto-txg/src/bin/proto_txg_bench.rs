use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BranchEpoch, BranchId, DurabilityMode, InodeGen,
    InodeId, InodeMeta, LatencyRecorder, MetaOp, MutationPlan, OperationId, Predicate, TxOutcome,
    TxgCoordinator, WorkspaceId,
};
use proto_meta::{MemKv, MemTreeWalEngine, MutableHeadEngine, RedbKv};
use proto_txg::TxgEngine;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;
use tempfile::tempdir;

fn run_worker_sweep(
    label: &str,
    durability: DurabilityMode,
    txg: Arc<TxgEngine<impl proto_common::MetadataEngine + 'static>>,
    workers: usize,
    ops_per_worker: usize,
    multi_volume_branches: usize,
    report: &mut BenchReport,
) {
    let op_seq = Arc::new(AtomicU64::new(100));
    let inode_seq = Arc::new(AtomicU64::new(10_000));
    let t_wall = Instant::now();
    let mut handles = Vec::with_capacity(workers);

    for w in 0..workers {
        let t = Arc::clone(&txg);
        let ops_c = Arc::clone(&op_seq);
        let ino_c = Arc::clone(&inode_seq);
        handles.push(thread::spawn(move || {
            let mut lats = Vec::with_capacity(ops_per_worker);
            let mut waits_ns = Vec::with_capacity(ops_per_worker);
            let mut retries = 0u64;
            let branch = BranchId((w % multi_volume_branches.max(1)) as u64);
            let ws = WorkspaceId((w + 1) as u64);

            for j in 0..ops_per_worker {
                let iid = InodeId(ino_c.fetch_add(1, Ordering::Relaxed));
                let oid = OperationId(ops_c.fetch_add(1, Ordering::Relaxed));
                let name = format!("w{w}_op{j}");
                let plan = MutationPlan::new(
                    oid,
                    ws,
                    branch,
                    BranchEpoch(1),
                    vec![Predicate::NotExists {
                        parent: InodeId(1),
                        name: name.clone(),
                    }],
                    vec![
                        MetaOp::CreateInode {
                            inode: InodeMeta::new_file(iid, InodeGen(1), 0o644),
                        },
                        MetaOp::PutDentry {
                            parent: InodeId(1),
                            name,
                            target: iid,
                        },
                    ],
                );
                let t0 = Instant::now();
                let (out, qwait) = t.submit_with_queue_wait(plan);
                lats.push(t0.elapsed());
                waits_ns.push(qwait.as_nanos() as f64 / 1000.0);
                if matches!(out, TxOutcome::Conflict(_)) {
                    retries += 1;
                }
            }
            (lats, waits_ns, retries)
        }));
    }

    let mut rec = LatencyRecorder::with_capacity(workers * ops_per_worker);
    let mut wait_sum_us = 0.0f64;
    let mut total_retries = 0u64;
    let mut total_ops = 0usize;
    for h in handles {
        let (lats, waits, r) = h.join().unwrap();
        for d in lats {
            rec.record(d);
        }
        for w in waits {
            wait_sum_us += w;
        }
        total_retries += r;
        total_ops += ops_per_worker;
    }
    if durability == DurabilityMode::Durable {
        for b in 0..multi_volume_branches.max(1) {
            let _ = txg.fsync_branch(BranchId(b as u64));
        }
    }
    let wall = t_wall.elapsed();
    let stats = rec.finish_with_elapsed(wall);
    let m = txg.metrics();

    let mut metrics = BTreeMap::new();
    metrics.insert("workers".into(), workers as f64);
    metrics.insert("mean_queue_wait_us".into(), wait_sum_us / total_ops.max(1) as f64);
    metrics.insert("conflict_rate".into(), total_retries as f64 / total_ops.max(1) as f64);
    metrics.insert("avg_batch_size".into(), m.total_committed as f64 / m.total_batches.max(1) as f64);

    report.push(BenchRecord {
        prototype: "proto-b".into(),
        engine_or_variant: label.into(),
        workload: format!("workers_{workers}_branches_{multi_volume_branches}"),
        durability,
        stats,
        metrics,
    });
}

fn main() {
    let args = BenchArgs::from_cli_args();
    let mut report = BenchReport::new(
        "Stage 0A Prototype B: Single Pool Writer, Group Commit & TXG Barrier",
        &args,
    );

    let worker_counts = [1usize, 4, 16, 64];
    let ops_per_worker = match args.tier {
        BenchTier::CiFast => 40,
        BenchTier::Decision => 150,
    };

    for &workers in &worker_counts {
        // 1. Writeback on Route D + WAL
        {
            let tmp = tempdir().unwrap();
            let meta = Arc::new(
                MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Writeback, 20_000)
                    .unwrap(),
            );
            let txg = Arc::new(TxgEngine::new(meta, 64, 64));
            run_worker_sweep(
                "RouteD+WAL-Writeback",
                DurabilityMode::Writeback,
                Arc::clone(&txg),
                workers,
                ops_per_worker,
                1,
                &mut report,
            );
            drop(txg);
        }
        // 2. True Group-Commit Batched Durable TXG (WAL appends buffered per op, ONE sync_durable per TXG batch!)
        {
            let tmp = tempdir().unwrap();
            let meta = Arc::new(
                MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Writeback, 20_000)
                    .unwrap(),
            );
            let txg = Arc::new(TxgEngine::new_with_batch_durability(
                meta,
                64,
                64,
                DurabilityMode::Durable,
            ));
            run_worker_sweep(
                "RouteD+WAL-GroupCommit-Durable-TXG",
                DurabilityMode::Durable,
                Arc::clone(&txg),
                workers,
                ops_per_worker,
                1,
                &mut report,
            );
            drop(txg);
        }
        // 3. Per-Op Immediate Durable on Route D + WAL (unbatched fsync reference)
        {
            let tmp = tempdir().unwrap();
            let meta = Arc::new(
                MemTreeWalEngine::open_or_recover(tmp.path(), DurabilityMode::Durable, 20_000)
                    .unwrap(),
            );
            let txg = Arc::new(TxgEngine::new(meta, 64, 64));
            run_worker_sweep(
                "RouteD+WAL-PerOp-Durable-TXG",
                DurabilityMode::Durable,
                Arc::clone(&txg),
                workers,
                (ops_per_worker / 3).max(10),
                1,
                &mut report,
            );
            drop(txg);
        }
        // 4. Durable on MutableHead + redb
        {
            let tmp = tempdir().unwrap();
            let meta = Arc::new(
                MutableHeadEngine::new(
                    "mh-redb",
                    Arc::new(RedbKv::open(&tmp.path().join("txg.redb"), DurabilityMode::Durable).unwrap()),
                )
                .unwrap(),
            );
            let txg = Arc::new(TxgEngine::new(meta, 64, 64));
            run_worker_sweep(
                "MutableHead+redb-Durable-TXG",
                DurabilityMode::Durable,
                Arc::clone(&txg),
                workers,
                (ops_per_worker / 5).max(10),
                1,
                &mut report,
            );
            drop(txg);
        }
        // 4. Volatile single-branch vs 4-branch baseline
        {
            let meta = Arc::new(MemTreeWalEngine::new_volatile());
            let txg = Arc::new(TxgEngine::new(meta, 64, 64));
            run_worker_sweep(
                "RouteD-Volatile",
                DurabilityMode::Volatile,
                Arc::clone(&txg),
                workers,
                ops_per_worker,
                1,
                &mut report,
            );
            drop(txg);
        }
    }

    // Keep unused import MemKv quiet if not used directly here
    let _ = std::any::type_name::<MemKv>();

    let base = Path::new(&args.out_dir).join(format!("proto-b-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype B reports:\n  JSON: {jp}\n  MD:   {mp}");
}
