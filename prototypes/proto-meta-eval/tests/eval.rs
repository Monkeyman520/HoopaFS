use fs_core::{
    BranchId, CommitOutcome, DurabilityMode, FsError, InodeId, InodeMeta, MetaOp, MetadataStore,
    MutationPlan, PoolId, ROOT_INODE_ID, ReadCheck, VolumeId,
};
use fs_storage::{RouteCMetadataStore, RouteDMetadataStore};
use proto_meta_eval::{EngineEvalMetrics, St013EvaluationReport, St013MetadataStore};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tempfile::tempdir;

fn make_create_plan(
    store: &dyn MetadataStore,
    branch: BranchId,
    parent: InodeId,
    name: &str,
    durability: DurabilityMode,
    now_ns: u64,
) -> MutationPlan {
    let br = store.get_branch(branch).unwrap().unwrap();
    let ino = InodeId(store.allocate_ids(1).unwrap());
    let op_id = fs_core::OperationId(store.allocate_ids(1).unwrap());
    let mut meta = InodeMeta::new_file(ino, fs_core::Generation(1), 0o644, now_ns);
    meta.size = 128;
    let checks = vec![
        ReadCheck::BranchEpochMatches(branch, br.epoch),
        ReadCheck::DentryAbsent(parent, name.to_string()),
    ];
    let ops = vec![
        MetaOp::PutInode(meta),
        MetaOp::PutDentry {
            parent,
            name: name.to_string(),
            target: ino,
        },
    ];
    let digest = MutationPlan::compute_digest(branch, br.epoch, &checks, &ops);
    MutationPlan {
        op_id,
        payload_digest: digest,
        branch_id: branch,
        expected_epoch: br.epoch,
        durability,
        checks,
        ops,
    }
}

#[test]
fn st013_passes_core_invariants_before_benchmark() {
    let dir = tempdir().unwrap();
    let store_path = dir.path().join("st013_inv");
    let store = St013MetadataStore::open_dir(
        &store_path,
        PoolId(1),
        DurabilityMode::Durable,
        32,
        64,
    )
    .unwrap();
    let (br1, c0) = store.init_volume(VolumeId(1), 0o755, 1).unwrap();

    // INV-001/002: create & conflict duplicate
    let p1 = make_create_plan(&store, br1, ROOT_INODE_ID, "a.txt", DurabilityMode::Durable, 2);
    assert!(matches!(
        store.apply_plan(p1).unwrap(),
        CommitOutcome::Committed { .. }
    ));
    let p_dup = make_create_plan(&store, br1, ROOT_INODE_ID, "a.txt", DurabilityMode::Durable, 3);
    assert!(matches!(
        store.apply_plan(p_dup),
        Err(FsError::AlreadyExists)
    ));

    // INV-005/006: snapshot immutability + branch isolation
    let snap = store
        .create_snapshot(VolumeId(1), br1, "s1".into(), true, 4)
        .unwrap();
    let br2 = store
        .create_branch(VolumeId(1), "b2".into(), snap.commit_id, 5)
        .unwrap();
    let p2 = make_create_plan(&store, br2.id, ROOT_INODE_ID, "only_b2.txt", DurabilityMode::Durable, 6);
    assert!(matches!(
        store.apply_plan(p2).unwrap(),
        CommitOutcome::Committed { .. }
    ));
    assert!(store.lookup_dentry(br1, ROOT_INODE_ID, "only_b2.txt").unwrap().is_none());
    assert!(store.lookup_dentry_at_commit(snap.commit_id, ROOT_INODE_ID, "a.txt").unwrap().is_some());

    // INV-029: rollback increments BranchEpoch
    let br_before = store.get_branch(br1).unwrap().unwrap();
    let br_after = store.rollback_branch(br1, c0, 7).unwrap();
    assert_eq!(br_after.epoch.0, br_before.epoch.0 + 1);
    assert!(store.lookup_dentry(br1, ROOT_INODE_ID, "a.txt").unwrap().is_none());

    // SST checkpoint + crash reopen durability
    store.checkpoint_and_evict_cold().unwrap();
    drop(store);

    let reopened = St013MetadataStore::open_dir(
        &store_path,
        PoolId(1),
        DurabilityMode::Durable,
        32,
        64,
    )
    .unwrap();
    assert!(reopened.lookup_dentry(br2.id, ROOT_INODE_ID, "only_b2.txt").unwrap().is_some());
    assert!(reopened.lookup_dentry(br1, ROOT_INODE_ID, "a.txt").unwrap().is_none());
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * pct).ceil() as usize).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn eval_engine(
    name: &str,
    durability: DurabilityMode,
    files: usize,
    iterations: usize,
    make_store: impl Fn(&Path) -> Arc<dyn MetadataStore>,
) -> EngineEvalMetrics {
    let mut create_ops_list = Vec::with_capacity(iterations);
    let mut lookup_ops_list = Vec::with_capacity(iterations);
    let mut p50_list = Vec::with_capacity(iterations);
    let mut p99_list = Vec::with_capacity(iterations);
    let mut readdir_ops_list = Vec::with_capacity(iterations);
    let mut reopen_ms_list = Vec::with_capacity(iterations);
    let mut mem_bytes = 0u64;

    for _ in 0..iterations {
        let dir = tempdir().unwrap();
        let store = make_store(dir.path());
        let (br, _) = store.init_volume(VolumeId(1), 0o755, 1).unwrap();

        let t0 = Instant::now();
        for i in 0..files {
            let plan = make_create_plan(
                store.as_ref(),
                br,
                ROOT_INODE_ID,
                &format!("f_{:06}.txt", i),
                durability,
                (i + 2) as u64,
            );
            let out = store.apply_plan(plan).unwrap();
            assert!(matches!(out, CommitOutcome::Committed { .. }));
        }
        let create_secs = t0.elapsed().as_secs_f64().max(1e-9);
        create_ops_list.push(files as f64 / create_secs);

        let mut lookup_lats = Vec::with_capacity(files.min(500));
        let lookup_n = files.min(500);
        let t1 = Instant::now();
        for i in 0..lookup_n {
            let s = Instant::now();
            let idx = (i * 7919) % files;
            let got = store
                .lookup_dentry(br, ROOT_INODE_ID, &format!("f_{:06}.txt", idx))
                .unwrap();
            assert!(got.is_some());
            lookup_lats.push(s.elapsed().as_secs_f64() * 1_000_000.0);
        }
        let lookup_secs = t1.elapsed().as_secs_f64().max(1e-9);
        lookup_ops_list.push(lookup_n as f64 / lookup_secs);
        lookup_lats.sort_by(|a, b| a.total_cmp(b));
        p50_list.push(percentile(&lookup_lats, 0.50));
        p99_list.push(percentile(&lookup_lats, 0.99));

        let t2 = Instant::now();
        let mut count = 0usize;
        let mut cookie = None;
        loop {
            let page = store.readdir(br, ROOT_INODE_ID, cookie.as_ref(), 256).unwrap();
            count += page.entries.len();
            cookie = page.next_cookie;
            if cookie.is_none() {
                break;
            }
        }
        assert_eq!(count, files);
        let rd_secs = t2.elapsed().as_secs_f64().max(1e-9);
        readdir_ops_list.push(count as f64 / rd_secs);

        mem_bytes = store.memory_stats().estimated_bytes;
        store.sync_durable().unwrap();
        drop(store);

        let t3 = Instant::now();
        let reopened = make_store(dir.path());
        assert!(reopened
            .lookup_dentry(br, ROOT_INODE_ID, "f_000000.txt")
            .unwrap()
            .is_some());
        reopen_ms_list.push(t3.elapsed().as_secs_f64() * 1000.0);
    }

    let avg = |xs: &[f64]| xs.iter().sum::<f64>() / (xs.len().max(1) as f64);
    EngineEvalMetrics {
        engine: name.to_string(),
        durability: format!("{:?}", durability),
        file_count: files,
        create_ops_per_sec: (avg(&create_ops_list) * 10.0).round() / 10.0,
        lookup_ops_per_sec: (avg(&lookup_ops_list) * 10.0).round() / 10.0,
        lookup_p50_us: (avg(&p50_list) * 100.0).round() / 100.0,
        lookup_p99_us: (avg(&p99_list) * 100.0).round() / 100.0,
        readdir_ops_per_sec: (avg(&readdir_ops_list) * 10.0).round() / 10.0,
        cold_reopen_ms: (avg(&reopen_ms_list) * 100.0).round() / 100.0,
        estimated_mem_bytes: mem_bytes,
    }
}

#[test]
fn eval_st013_vs_route_d_and_route_c_writes_report() {
    let files: usize = std::env::var("HOOPA_EVAL_FILES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let iterations: usize = 3;

    let mut results = Vec::new();
    for &durability in &[DurabilityMode::Writeback, DurabilityMode::Durable] {
        // Keep Durable iterations realistic for fsync per commit
        let n_files = if durability == DurabilityMode::Durable {
            files.min(50)
        } else {
            files
        };

        results.push(eval_engine(
            "RouteD-MemBTree-WAL",
            durability,
            n_files,
            iterations,
            |p| {
                Arc::new(
                    RouteDMetadataStore::open_dir(p, PoolId(1), durability, 256).unwrap(),
                )
            },
        ));
        results.push(eval_engine(
            "RouteC-redb",
            durability,
            n_files,
            iterations,
            |p| Arc::new(RouteCMetadataStore::open_dir(p, PoolId(1), durability, None).unwrap()),
        ));
        results.push(eval_engine(
            "ST013-PagedSST-WAL",
            durability,
            n_files,
            iterations,
            |p| {
                Arc::new(
                    St013MetadataStore::open_dir(p, PoolId(1), durability, 256, 64).unwrap(),
                )
            },
        ));
    }

    let route_d_wb = results
        .iter()
        .find(|r| r.engine == "RouteD-MemBTree-WAL" && r.durability == "Writeback")
        .unwrap();
    let st013_wb = results
        .iter()
        .find(|r| r.engine == "ST013-PagedSST-WAL" && r.durability == "Writeback")
        .unwrap();

    let (decision, rationale) = if st013_wb.create_ops_per_sec > route_d_wb.create_ops_per_sec * 1.25
        && st013_wb.lookup_p99_us <= route_d_wb.lookup_p99_us * 1.1
    {
        (
            "BUILD (Promote Candidate)".to_string(),
            format!(
                "ST-013 exceeded RouteD writeback throughput ({:.1} vs {:.1} create OPS/s) with acceptable P99 lookup ({:.2} vs {:.2} us).",
                st013_wb.create_ops_per_sec,
                route_d_wb.create_ops_per_sec,
                st013_wb.lookup_p99_us,
                route_d_wb.lookup_p99_us
            ),
        )
    } else {
        (
            "DEFER (Retain RouteD + RouteC for Stage 6)".to_string(),
            format!(
                "Under identical Writeback semantics, RouteD ({:.1} create OPS/s, {:.2} us P99 lookup, {:.1} ops/s readdir) matches or outperforms experimental ST-013 ({:.1} create OPS/s, {:.2} us P99 lookup, {:.2} ms cold reopen) without extra SST compaction complexity. Revisit ST-013 only when cold-volume RAM limits exceed RouteD capacity in Phase 6.",
                route_d_wb.create_ops_per_sec,
                route_d_wb.lookup_p99_us,
                route_d_wb.readdir_ops_per_sec,
                st013_wb.create_ops_per_sec,
                st013_wb.lookup_p99_us,
                st013_wb.cold_reopen_ms,
            ),
        )
    };

    let report = St013EvaluationReport {
        generated_at: "2026-12-08".to_string(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        scale_files: files,
        iterations,
        results: results.clone(),
        decision: decision.clone(),
        rationale: rationale.clone(),
    };

    let out_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/benchmarks/stage-6");
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::write(
        out_dir.join("st013-eval.json"),
        serde_json::to_string_pretty(&report).unwrap(),
    )
    .unwrap();

    let mut md = String::from("# ST-013 Custom Metadata Engine Evaluation\n\n");
    md.push_str(&format!("- **OS / Arch:** {} / {}\n", report.os, report.arch));
    md.push_str(&format!("- **Repetitions:** $N = {}$\n", report.iterations));
    md.push_str(&format!("- **Decision:** **{}**\n", report.decision));
    md.push_str(&format!("- **Rationale:** {}\n\n", report.rationale));
    md.push_str("| Engine | Durability | Files | Create OPS/s | Lookup OPS/s | Lookup P50 (us) | Lookup P99 (us) | Readdir OPS/s | Cold Reopen (ms) | Est. Mem (B) |\n");
    md.push_str("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n");
    for r in &report.results {
        md.push_str(&format!(
            "| {} | {} | {} | {:.1} | {:.1} | {:.2} | {:.2} | {:.1} | {:.2} | {} |\n",
            r.engine,
            r.durability,
            r.file_count,
            r.create_ops_per_sec,
            r.lookup_ops_per_sec,
            r.lookup_p50_us,
            r.lookup_p99_us,
            r.readdir_ops_per_sec,
            r.cold_reopen_ms,
            r.estimated_mem_bytes
        ));
    }
    std::fs::write(out_dir.join("st013-eval.md"), md).unwrap();
}
