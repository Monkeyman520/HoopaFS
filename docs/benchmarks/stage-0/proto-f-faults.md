# Stage 0A Prototype F: Crash Recovery, 5-State GC & Epoch Rollback Report

- **Seed:** `20261207` | **Crash Iterations:** `250`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_recovery_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

| Check / Invariant | Observed Result | Status |
| --- | --- | --- |
| Data-First, Metadata-Second (`INV-003`, `INV-010`, `INV-020`) | 0 violations (86 orphans cleaned) | PASS |
| Silent Bit-Flip Detection | 16/16 detected | PASS |
| Hybrid GC Reachable Safety (`INV-009`) | 0 reachable lost | PASS |
| GC No-Resurrection (`INV-022`) | 20 resurrection attempts blocked | PASS |
| Compaction ReaderPin Safety (`INV-023`) | 0 pin violations | PASS |
| ENOSPC Pool Reserves (`INV-028`) | user_enospc=true, reserve_progress=true | PASS |
| Same-Epoch Open-Unlinked Handle (`INV-008`) | true | PASS |
| Rollback Epoch `ESTALE` & Dirty Discard (`INV-029`) | estale=true, dirty_discarded=true, hooks=1 | PASS |
