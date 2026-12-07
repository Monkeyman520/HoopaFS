use proto_common::{BenchArgs, BenchTier};
use proto_recovery::run_fault_campaigns;
use std::fs;
use std::path::Path;

fn main() {
    let args = BenchArgs::from_cli_args();
    let iterations = match args.tier {
        BenchTier::CiFast => 100usize,
        BenchTier::Decision => 250usize,
    };
    let summary = run_fault_campaigns(args.seed, iterations);

    let out_dir = Path::new(&args.out_dir);
    fs::create_dir_all(out_dir).unwrap();
    let json_path = out_dir.join("proto-f-faults.json");
    let md_path = out_dir.join("proto-f-faults.md");

    fs::write(&json_path, serde_json::to_string_pretty(&summary).unwrap()).unwrap();

    let md = format!(
        "# Stage 0A Prototype F: Crash Recovery, 5-State GC & Epoch Rollback Report\n\n\
         - **Seed:** `{}` | **Crash Iterations:** `{}`\n\
         - **Command:** `{}`\n\n\
         | Check / Invariant | Observed Result | Status |\n\
         | --- | --- | --- |\n\
         | Data-First, Metadata-Second (`INV-003`, `INV-010`, `INV-020`) | {} violations ({} orphans cleaned) | {} |\n\
         | Silent Bit-Flip Detection | {}/{} detected | {} |\n\
         | Hybrid GC Reachable Safety (`INV-009`) | {} reachable lost | {} |\n\
         | GC No-Resurrection (`INV-022`) | {} resurrection attempts blocked | {} |\n\
         | Compaction ReaderPin Safety (`INV-023`) | {} pin violations | {} |\n\
         | ENOSPC Pool Reserves (`INV-028`) | user_enospc={}, reserve_progress={} | {} |\n\
         | Same-Epoch Open-Unlinked Handle (`INV-008`) | {} | {} |\n\
         | Rollback Epoch `ESTALE` & Dirty Discard (`INV-029`) | estale={}, dirty_discarded={}, hooks={} | {} |\n",
        summary.seed,
        summary.crash_iterations,
        args.command,
        summary.data_first_violations,
        summary.orphan_blobs_cleaned,
        if summary.data_first_violations == 0 { "PASS" } else { "FAIL" },
        summary.silent_corruptions_detected,
        summary.silent_corruptions_injected,
        if summary.silent_corruptions_detected == summary.silent_corruptions_injected { "PASS" } else { "FAIL" },
        summary.gc_reachable_loss_count,
        if summary.gc_reachable_loss_count == 0 { "PASS" } else { "FAIL" },
        summary.gc_resurrection_attempts_blocked,
        if summary.gc_resurrection_attempts_blocked >= 20 { "PASS" } else { "FAIL" },
        summary.compaction_pin_violations,
        if summary.compaction_pin_violations == 0 { "PASS" } else { "FAIL" },
        summary.enospc_user_rejected,
        summary.enospc_reserve_forward_progress,
        if summary.enospc_user_rejected && summary.enospc_reserve_forward_progress { "PASS" } else { "FAIL" },
        summary.same_epoch_unlinked_handle_ok,
        if summary.same_epoch_unlinked_handle_ok { "PASS" } else { "FAIL" },
        summary.rollback_estale_enforced,
        summary.dirty_buffers_discarded,
        summary.invalidation_hooks_fired,
        if summary.rollback_estale_enforced && summary.dirty_buffers_discarded && summary.invalidation_hooks_fired == 1 { "PASS" } else { "FAIL" },
    );
    fs::write(&md_path, md).unwrap();
    println!(
        "Wrote Prototype F reports:\n  JSON: {}\n  MD:   {}",
        json_path.display(),
        md_path.display()
    );
}
