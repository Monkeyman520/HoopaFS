use proto_common::{
    BenchArgs, BenchRecord, BenchReport, BenchTier, BranchEpoch, BranchId, DurabilityMode, InodeGen,
    InodeId, InodeMeta, LatencyRecorder, MetaOp, MutationPlan, OperationId, Predicate, WorkspaceId,
};
use proto_meta::MemTreeWalEngine;
use proto_remote_sim::{RemoteSimConfig, RemoteSimEngine};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

fn main() {
    let args = BenchArgs::from_cli_args();
    let mut report = BenchReport::new(
        "Stage 0B Prototype H: Remote Simulation, Transaction Caps & Unknown Idempotency",
        &args,
    );

    let ops_per_rtt = match args.tier {
        BenchTier::CiFast => 20usize,
        BenchTier::Decision => 40usize,
    };

    for rtt_ms in [0u64, 5, 25] {
        for drop_prob in [0.0f64, 0.25] {
            let meta = Arc::new(MemTreeWalEngine::new_volatile());
            let cfg = RemoteSimConfig {
                base_rtt_ms: rtt_ms,
                jitter_ms: if rtt_ms > 0 { 1 } else { 0 },
                drop_response_prob: drop_prob,
                lease_ttl_ms: 60_000,
                ..Default::default()
            };
            let remote =
                RemoteSimEngine::open_checked(meta, cfg, DurabilityMode::Writeback).unwrap();
            let lease = remote.acquire_lease();

            let mut rec = LatencyRecorder::with_capacity(ops_per_rtt);
            for i in 0..ops_per_rtt {
                let iid = InodeId(1000 + i as u64);
                let mut plan = MutationPlan::new(
                    OperationId(i as u64 + 1),
                    WorkspaceId(1),
                    BranchId(0),
                    BranchEpoch(1),
                    vec![Predicate::NotExists {
                        parent: InodeId(1),
                        name: format!("r_{i}"),
                    }],
                    vec![
                        MetaOp::CreateInode {
                            inode: InodeMeta::new_file(iid, InodeGen(1), 0o644),
                        },
                        MetaOp::PutDentry {
                            parent: InodeId(1),
                            name: format!("r_{i}"),
                            target: iid,
                        },
                    ],
                );
                plan.payload_digest =
                    RemoteSimEngine::<MemTreeWalEngine>::compute_plan_digest(&plan);
                let t0 = Instant::now();
                let _ = remote.submit_with_idempotent_retry(&plan, lease).unwrap();
                rec.record(t0.elapsed());
            }

            let mut m = BTreeMap::new();
            m.insert("rtt_ms".into(), rtt_ms as f64);
            m.insert("drop_prob".into(), drop_prob);
            m.insert(
                "unknown_outcomes".into(),
                remote
                    .unknown_outcomes_returned
                    .load(std::sync::atomic::Ordering::Relaxed) as f64,
            );
            m.insert(
                "idempotent_hits".into(),
                remote
                    .idempotent_cache_hits
                    .load(std::sync::atomic::Ordering::Relaxed) as f64,
            );
            report.push(BenchRecord {
                prototype: "proto-h".into(),
                engine_or_variant: format!("RemoteSim-rtt{rtt_ms}ms-drop{drop_prob:.2}"),
                workload: "idempotent_commit_with_unknown_retry".into(),
                durability: DurabilityMode::Writeback,
                stats: rec.finish(),
                metrics: m,
            });
        }
    }

    let base = Path::new(&args.out_dir).join(format!("proto-h-{}", args.tier));
    let (jp, mp) = report.write_outputs(&base).unwrap();
    println!("Wrote Prototype H reports:\n  JSON: {jp}\n  MD:   {mp}");
}
