# HoopaFS (UVFS) Stage 0 Architecture Prototype & Technology Freeze Report

> **Status:** Complete (Windows Host + WSL2 Arch Linux FUSE Verified & Frozen)
> **Date:** 2026-12-07
> **Seed:** `20261207`
> **Source Spec:** [.grimoire/spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md](../.grimoire/spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)

---

## 1. Test Environment & Reproducibility

- **Host OS / Arch:** `windows / x86_64`
- **CPU / Memory:** 11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz (4C / 8T), 31.7 GiB RAM
- **Toolchain:** `rustc 1.96.1 (31fca3adb 2026-06-26)` / `cargo 1.96.1 (356927216 2026-06-26)`
- **WSL2 Linux Environment (`archlinux`):** `Linux 6.18.58.1-microsoft-standard-WSL2 / x86_64`, `rustc 1.97.1 (8bab26f4f 2026-07-14)`, `libfuse3 3.18.3` (`pkg-config --modversion fuse3`), `/usr/sbin/fusermount3`, `/dev/fuse` present. Built cleanly via `CARGO_TARGET_DIR=/tmp/hoopafs-linux-target` (`#[cfg(target_os = "linux")]` isolated from Windows `target/`).
- **Fairness Rule:** All benchmark tables below group measurements strictly by `DurabilityMode` (`Volatile` / `Writeback` / `Durable`).

### Reproducible Commands

```powershell
# 1. Full 9-crate unit, conformance, property, and fault-injection test suite (25/25 pass, 0 warnings)
cd d:\HoopaFS\prototypes
cargo test --workspace

# 2. Build optimized release benchmark binaries
cargo build --release --bins

# 3. Execute Stage 0A + Stage 0B benchmarks from repository root
cd d:\HoopaFS
prototypes\target\release\proto_meta_bench.exe --tier ci-fast --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_meta_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_txg_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_layout_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_recovery_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_workspace_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_io_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_image_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
prototypes\target\release\proto_remote_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0
```

```bash
# 4. WSL2 Linux (archlinux) real kernel FUSE verification & fuser vs fuse3 benchmark
cd /mnt/d/HoopaFS/prototypes
CARGO_TARGET_DIR=/tmp/hoopafs-linux-target cargo test -p proto-io -- --nocapture
CARGO_TARGET_DIR=/tmp/hoopafs-linux-target cargo build --release --bin proto_io_bench
cd /mnt/d/HoopaFS
/tmp/hoopafs-linux-target/release/proto_io_bench --tier decision --seed 20261207 --out docs/benchmarks/stage-0
```

### Raw Evidence Index

| Prototype | Markdown Report | Raw JSON |
| --- | --- | --- |
| A (CI Fast) | [proto-a-ci-fast.md](./benchmarks/stage-0/proto-a-ci-fast.md) | [proto-a-ci-fast.json](./benchmarks/stage-0/proto-a-ci-fast.json) |
| A (Decision) | [proto-a-decision.md](./benchmarks/stage-0/proto-a-decision.md) | [proto-a-decision.json](./benchmarks/stage-0/proto-a-decision.json) |
| B (Decision) | [proto-b-decision.md](./benchmarks/stage-0/proto-b-decision.md) | [proto-b-decision.json](./benchmarks/stage-0/proto-b-decision.json) |
| C (Decision) | [proto-c-decision.md](./benchmarks/stage-0/proto-c-decision.md) | [proto-c-decision.json](./benchmarks/stage-0/proto-c-decision.json) |
| D (Decision) | [proto-d-decision.md](./benchmarks/stage-0/proto-d-decision.md) | [proto-d-decision.json](./benchmarks/stage-0/proto-d-decision.json) |
| E (Windows Decision) | [proto-e-decision.md](./benchmarks/stage-0/proto-e-decision.md) | [proto-e-decision.json](./benchmarks/stage-0/proto-e-decision.json) |
| E (WSL2 Linux FUSE) | [proto-e-linux-fuse-decision.md](./benchmarks/stage-0/proto-e-linux-fuse-decision.md) | [proto-e-linux-fuse-decision.json](./benchmarks/stage-0/proto-e-linux-fuse-decision.json) |
| F (Faults) | [proto-f-faults.md](./benchmarks/stage-0/proto-f-faults.md) | [proto-f-faults.json](./benchmarks/stage-0/proto-f-faults.json) |
| G (Decision) | [proto-g-decision.md](./benchmarks/stage-0/proto-g-decision.md) | [proto-g-decision.json](./benchmarks/stage-0/proto-g-decision.json) |
| H (Decision) | [proto-h-decision.md](./benchmarks/stage-0/proto-h-decision.md) | [proto-h-decision.json](./benchmarks/stage-0/proto-h-decision.json) |

---

## 2. Stage 0A Empirical Findings (Foundational Decisions)

### 2.1 Prototype A — Four-Way Metadata Engine Comparison (Decision Tier: 10,000 files, Depth 1–64)

| Engine / Variant | Durability | Depth-1 Lookup (OPS/s) | Depth-64 Read Amp | Single Create TX (OPS/s, P99 us) | Readdir-200 (OPS/s) | Snapshot Create (P50 us) | Bytes Written (10K populate) | RAM / Inode (B) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `A:MVCC-Mem` | Volatile | 415,877.4 | 29.28x | 166,924.0 (8.3) | 68.3 | 1.3 | 2,140,855 | 341.88 |
| `B:CoWTree-Mem` | Volatile | 69,522.1 | 1.02x | 12,454.5 (239.2) | 169.4 | 1.3 | 59,673,948 | 6,365.79 |
| `C:MutableHead-Mem` | Volatile | 798,189.7 | 76.26x | 190,325.7 (7.2) | 119.9 | 2.6 | 2,468,798 | 374.48 |
| `D:ArcTree-Volatile` | Volatile | 1,423,224.2 | 0.82x | 82,376.7 (24.1) | 294.4 | 0.1 | 0 | 264.04 |
| `A:MVCC-SQLite-NORMAL` | Writeback | 58,177.0 | 53.06x | 6,178.0 (1,164.5) | 50.6 | 43.9 | 6,807,080 | 0 |
| `D:ArcTree+WAL-Writeback` | Writeback | 1,115,075.8 | 0.47x | 43,020.7 (51.9) | 281.1 | 0.3 | 2,350,712 | 264.04 |
| `A:MVCC-redb` | Durable | 182,000.8 | 58.08x | 637.5 (4,375.6) | 88.4 | 1,332.3 | 8,957,952 | 0 |
| `A:MVCC-SQLite-FULL` | Durable | 68,723.3 | 51.35x | 672.9 (4,520.2) | 61.2 | 1,242.9 | 6,807,080 | 0 |
| `B:CoWTree-redb` | Durable | 56,861.4 | 1.06x | 574.0 (4,716.7) | 153.9 | 1,418.0 | 135,278,592 | 0 |
| `C:MutableHead-redb` | Durable | 452,990.9 | 134.77x | 648.8 (4,585.8) | 159.7 | 1,504.9 | 8,957,952 | 0 |
| `D:ArcTree+WAL-Durable` | Durable | 1,827,518.8 | 1.07x | 848.7 (2,360.2) | 327.0 | 1,030.3 | 2,350,712 | 264.04 |

- **Route D WAL Recovery Reopen (10K entries):** `94.1 ms` (`Durable`), `117.5 ms` (`Writeback`).
- **Key Takeaways:**
  - Route D (`Arc` Persistent B-Tree + Sequential CRC32C WAL) dominates depth-64 read stability (~1.07x vs 51x–135x in MVCC/MutableHead), snapshot/clone speed (`0.1–0.3 us` in-memory / `1.03 ms` WAL-durable), write amplification (`2.35 MB` vs `8.96 MB` MVCC/MutableHead and `135.28 MB` double-CoW B-Tree), and uses only `264 B/inode` in RAM.
  - Route B (`CoWTree-redb`) eliminates branch-depth amplification (`1.06x`) but exhibits **57.5x write amplification vs Route D WAL** (`135.3 MB` vs `2.35 MB`) from layering application B-Tree CoW atop `redb`'s CoW pages.
  - Route C (`MutableHead-redb`) delivers the fastest persistent out-of-RAM depth-1 point lookup (`453K OPS/s`), making it the strongest beyond-RAM / cold-volume fallback once periodic snapshot flattening caps chain depth.

### 2.2 Prototype B — Single Pool Writer, Group Commit & TXG Barrier

| Variant | Durability | 1 Worker (OPS/s, P99 us) | 16 Workers (OPS/s, P99 us) | 64 Workers (OPS/s, P99 us, Avg Batch) | Conflict Rate |
| --- | --- | ---: | ---: | ---: | ---: |
| `RouteD-Volatile` | Volatile | 17,829.1 (165.5) | 61,995.5 (958.6) | 62,433.0 (4,197.9, batch 57.8) | 0.00% |
| `RouteD+WAL-Writeback` | Writeback | 17,602.9 (329.5) | 57,019.2 (927.0) | 51,600.9 (3,796.7, batch 58.2) | 0.00% |
| `RouteD+WAL-GroupCommit-Durable-TXG` | Durable | 468.9 (5,399.1) | 10,342.1 (4,701.3) | **26,930.7 (4,547.9, batch 63.2)** | 0.00% |
| `RouteD+WAL-PerOp-Durable-TXG` | Durable | 524.6 (4,649.5) | 799.1 (27,464.9) | 807.6 (99,285.0, batch 61.5) | 0.00% |
| `MutableHead+redb-Durable-TXG` | Durable | 154.7 (8,562.9) | 589.1 (38,401.5) | 581.5 (163,776.4, batch 60.0) | 0.00% |

- **Key Takeaway:** Group Commit batching with one TXG `fsync` per batch boosts 64-worker `Durable` throughput by **33.3x** over per-op `fsync` (`26,930.7` vs `807.6 OPS/s`) with **0% spurious conflicts** across disjoint files on the same branch (`proto-txg` unit tests also verified intra-batch visibility, `DirEmpty` / `RenameCycle` conflict checks, fairness throttling, and `INV-020` barrier blocking on injected TXG sync failure).

### 2.3 Prototype C — Data Layout, Pack vs Directory & Single-File Live Image

- **Small Files (`Pack/Segment` 100,000 files vs `LocalDir-ST004` 10,000 `Writeback` / 500 `Durable`):**
  - `Pack-64MiB` (`Writeback`): **336,944.9 OPS/s**, `4` host inodes, `5` open syscalls, `196.7 ms` compaction vs `LocalDir-ST004` (`Writeback`, 10K): `724.8 OPS/s`, `10,257` host inodes, `10,000` opens (**~465x throughput gain**).
  - `Pack-64MiB` (`Durable` Group Commit): **101,167.1 OPS/s**, `404` fsync calls, `4` host inodes, `178.8 ms` compaction vs `LocalDir-ST004` (`Durable`, 500): `350.7 OPS/s`, `500` fsync calls (**~288x throughput gain**).
  - `Pack-16MiB` (`46.9 ms` compaction, `8.35 MB` temp peak) vs `Pack-64MiB` (`178.8 ms`, `33.4 MB` temp peak) vs `Pack-256MiB` (`620.4 ms`, `108.8 MB` temp peak): `64 MiB` balances throughput (`101.2K OPS/s`) and bounded compaction pause/temp space.
- **Single-File Live Image (`1,500` mixed source + 32 KiB build artifacts):**
  - `DualRegion-Container`: `Writeback` `6,548.3 OPS/s` (`space_amp = 1.59`); `Durable` batch-50 **`14,350.3 OPS/s`** (`space_amp = 1.59`, `11.3 MB` total file size).
  - `redb` inline sweep (`Durable` batch-50): `256 B` (`12,412.4 OPS/s`, `space_amp = 2.44`), `1 KiB` (`11,470.5 OPS/s`, `space_amp = 2.44`), `4 KiB` (`7,384.1 OPS/s`, `space_amp = 4.81`), `16 KiB` (`7,863.4 OPS/s`, `space_amp = 4.81`), `64 KiB` (`5,056.0 OPS/s`, `space_amp = 9.55`).
- **Chunk & Frozen-Lower Copy-Up:**
  - `Chunk-1024KiB` (`Writeback`, 4K random overwrite): `59,435.4 OPS/s`, P99 `29.5 us`, `write_amp = 1.00`.
  - `ExtentCopyUp` vs `FullCopyUp` (16 MiB Frozen Lower, 8x 4K patches): `32,768 B` written (`1.00x`, `19,612.7 OPS/s`) vs `16,805,888 B` written (`512.88x`, `160.2 OPS/s`).

### 2.4 Prototype F — Crash Recovery, Hybrid GC & Epoch Rollback (`250` Seeded Crashes)

| Check / Invariant | Observed Result | Status |
| --- | --- | --- |
| Data-First, Metadata-Second (`INV-003`, `INV-010`, `INV-020`) | `0` violations (`86` orphans cleaned) | PASS |
| Silent Bit-Flip Detection | `16/16` detected | PASS |
| Hybrid GC Reachable Safety (`INV-009`) | `0` reachable lost | PASS |
| GC No-Resurrection (`INV-022`) | `20` resurrection attempts blocked | PASS |
| Compaction ReaderPin Safety (`INV-023`) | `0` pin violations | PASS |
| ENOSPC Pool Reserves (`INV-028`) | `user_enospc=true`, `reserve_progress=true` | PASS |
| Same-Epoch Open-Unlinked Handle (`INV-008`) | `true` | PASS |
| Rollback Epoch `ESTALE` & Dirty Discard (`INV-029`) | `estale=true`, `dirty_discarded=true`, `hooks=1` | PASS |

---

## 3. Stage 0B Empirical Findings (Upper & Boundary Validation)

### 3.1 Prototype D — Active Workspace, Checkpoints & `apply_batch` (`1,000` Agent Forks)

| Mode | Fork 1K Agents (OPS/s, P50 us) | RAM / Workspace (B) | `apply_batch` 2-File (P50 us) | Ephemeral Ckpt Create (P50 us) | Ephemeral Rollback (P50 us) | Commit Snapshot (P50 us) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Volatile` | 4,770.5 (121.6) | 448.00 | 34.4 | 0.3 | 3.5 | 0.3 |
| `Writeback` | 3,845.6 (133.1) | 448.00 | 76.1 | 0.7 | 4.7 | 0.8 |

Verified `INV-030` (mid-batch quota/conflict aborts leave zero partial mutations), `INV-027` (`watch_commits` returns `ResyncRequired` on rollback/ring overflow), and `DualTrackQuota` CoW deletion isolation.

### 3.2 Prototype E — Handle Fast Path & Vectored IO (`Writeback`, 16 MiB File)

| Path / Variant | Workload | OPS/s | P50 (us) | P99 (us) | Path Resolutions |
| --- | --- | ---: | ---: | ---: | ---: |
| `HandleFastPath-L1Cache-read_into` | `read_4k_flushed` | 2,371,916.5 | 0.4 | 0.8 | 0 |
| `HandleFastPath-RangeRead-read_into` | `read_4k_flushed` | 266,315.1 | 3.2 | 6.3 | 0 |
| `Vectored-readv-4x4KiB` | `read_16k_vectored` | 132,273.4 | 6.2 | 24.8 | 0 |
| `PathVFS-PerOpOpen` | `read_4k_flushed` | 237,276.1 | 3.8 | 11.1 | 1,000 |
| `Native-OS-FileHandle` | `read_4k_flushed` | 337,342.1 | 2.7 | 6.8 | — |

- **Design Lesson Caught by Prototype E:** Initial uncached `HandleIoEngine` read whole 16 MiB blobs on every 4 KiB read (`73.1 OPS/s`); adding `PackSegmentStore::read_blob_range` (cached segment read handle + direct seek) and `L1 ImmutableBlobCache` elevated uncached range reads to `266.3K OPS/s` and L1 hot hits to `2.37M OPS/s` while preserving `BranchEpoch` (`ESTALE`), `Namespace` containment, capability revocation, and `DualTrackQuota` (`INV-011/012/013/021/029`).
- **WSL2 Linux FUSE Verification Complete:** `fuser 0.19.0` and `fuse3 0.10.0` were both mounted against `/dev/fuse` on WSL2 `archlinux`; see Section 3.2b and [ADR-0011](../.grimoire/adr/0011-freeze-linux-fuse-adapter-and-coherence.md).

### 3.2b Prototype E (WSL2 Linux) — `fuser` vs `fuse3` Kernel Mount Benchmark (`Writeback`, 16 MiB File)

| Path / Variant | Workload | OPS/s | P50 (us) | P99 (us) | P999 (us) | Notes |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `HandleFastPath-L1Cache-read_into` | `read_4k_flushed` | 1,970,897.7 | 0.4 | 0.9 | 1.3 | Zero path resolutions |
| `HandleFastPath-RangeRead-read_into` | `read_4k_flushed` | 591,548.1 | 1.4 | 9.6 | 36.1 | Cached segment seek read |
| `Native-Linux-FileHandle` | `read_4k_flushed` | 808,563.7 | 1.1 | 3.3 | 16.2 | WSL2 `/tmp` tmpfs file |
| `FUSE-fuser-StrictCoherence` | `read_4k_flushed` | **22,634.4** | **42.2** | **112.7** | **179.6** | `FOPEN_DIRECT_IO`, `ttl=0` |
| `FUSE-fuse3-StrictCoherence` | `read_4k_flushed` | 13,242.4 | 62.0 | 214.2 | 839.0 | `FOPEN_DIRECT_IO`, `ttl=0` |
| `FUSE-fuser-Balanced` | `read_4k_flushed` | 494,033.4 | 0.7 | 36.3 | 74.1 | `ttl=250ms` + `inval_inode` |
| `FUSE-fuser-ExclusiveMount` | `read_4k_flushed` | **498,261.7** | **0.7** | **34.2** | **84.7** | Kernel page cache, `ttl=60s` |
| `FUSE-fuse3-ExclusiveMount` | `read_4k_flushed` | 205,890.9 | 0.9 | 81.5 | 174.9 | Kernel page cache, `ttl=60s` |
| `Core-batch_stat` | `stat_ops` | 4,693,392.4 | 0.2 | 0.2 | 0.7 | In-core metadata stat |
| `Native-Linux-stat` | `stat_ops` | 1,599,920.6 | 0.6 | 0.9 | 1.9 | WSL2 `/tmp` stat |
| `FUSE-fuser-StrictCoherence-stat` | `stat_ops` | **11,349.4** | **75.1** | **253.4** | **690.5** | `1.69x` vs `fuse3` stat |
| `FUSE-fuse3-StrictCoherence-stat` | `stat_ops` | 6,702.0 | 133.8 | 373.4 | 853.1 | Uncached `getattr` |

- **Linux Kernel Coherence & Rollback `ESTALE` Tests (WSL2 `archlinux`, 4/4 pass):** Verified `StrictCoherence` immediate bidirectional Core <-> FUSE read/write visibility (`INV-013`), `Balanced` `inval_inode` cache purge on rollback, and `ESTALE` (`libc::ESTALE`) returned to pre-rollback open FUSE file descriptors (`INV-029`) across both `fuser` and `fuse3`.
- **Verdict:** Freeze **`fuser`** (`1.71x` faster `StrictCoherence` reads, `1.69x` faster `StrictCoherence` `stat`, `2.42x` faster `ExclusiveMount`, synchronous trait without Tokio coupling) with **`Strict Coherence`** as default mount mode.
### 3.3 Prototype G — Portable Image (`work.pfs`, 64 MiB) & BLAKE3 64 KiB Merkle Lazy Mount

- **64 MiB Export:** `89.8 ms` (`67,354,279 B` image).
- **Cold Lazy Mount (`10x` avg):** `328.9 OPS/s` (`P50 = 2.20 ms`, `bytes_read_ratio = 0.00` — reads Header/Manifest/Merkle Index only).
- **First 4 KiB Merkle-Verified Read:** `P50 = 107.9 us` (`P99 = 211.0 us`).
- **128 Random 4 KiB Merkle-Verified Reads:** `9,192.1 OPS/s` (`P50 = 81.2 us`, `P99 = 338.7 us`, `128` block proofs verified).
- **Safety:** Verified immediate rejection of single-byte data block tampering (`INV-026`, `INV-031`), unknown required feature flags, `../` path escapes, manifest integer/size bombs, and multi-repo `.git` diagnostics (`GIT_LFS`, `GIT_ALTERNATES`).

### 3.4 Prototype H — Remote Simulation, Transaction Caps & `Unknown` Idempotency

- `0 ms` RTT (`drop=0.25`): `113,282.4 OPS/s`, `12` `Unknown` outcomes resolved via `OperationId` cache (`12` hits, 0 duplicate appends, `INV-024`).
- `5 ms` RTT (`drop=0.00` vs `0.25`): `170.5 OPS/s` (`P50 = 5.70 ms`) vs `129.2 OPS/s` (`P50 = 6.44 ms`, `13` `Unknown` resolved idempotently).
- `25 ms` RTT (`drop=0.00` vs `0.25`): `38.5 OPS/s` (`P50 = 25.78 ms`) vs `29.2 OPS/s` (`P50 = 26.36 ms`).
- Verified upfront transaction cap rejection, payload-digest mismatch rejection on `OperationId` reuse, stale-lease fencing, and explicit `CapabilityUnsupported` refusal (`INV-025`).

---

## 4. Technology Selection Freeze Summary

| Decision Area | Frozen Selection | Rationale / Evidence | Final ADR |
| --- | --- | --- | --- |
| **Metadata Engine (Tiered)** | **Primary:** Route D (`Arc` Persistent B-Tree + CRC32C WAL + Checkpoint + TXG Group Commit)<br>**Beyond-RAM Fallback:** Route C (`Mutable Head + Snapshot Index` on `redb` with periodic flattening) | Route D delivers `1.83M` lookup OPS/s, `1.07x` depth-64 read amp, `264 B/inode`, `26.9K` 64-worker Durable TXG OPS/s. Route C provides `453K` persistent depth-1 OPS/s when datasets exceed RAM. Route B rejected (`57.5x` double-CoW write amp); Route A rejected as primary (`51x–58x` depth-64 read amp). | [ADR-0008](../.grimoire/adr/0008-freeze-tiered-metadata-engine.md) |
| **Local Data Backend & Live Image** | **Primary Local Backend:** `Pack/Segment` (`ST-011`, `64 MiB` segment default)<br>**Live Image (`work.img`):** `DualRegionContainer` primary; `redb` strict inline (`1 KiB` default, `16 KiB` hard cap) for embedded profile | `Pack-64MiB` yields `101.2K OPS/s` (`Durable`) across 100K small files with `4` host inodes (`~288x` over `LocalDir`). `DualRegion` achieves `14.35K OPS/s` (`1.59x` space amp) vs `redb-inline-64KiB` (`5.06K OPS/s`, `9.55x` space amp). | [ADR-0009](../.grimoire/adr/0009-freeze-pack-live-image-and-layout-thresholds.md) |
| **Layout Thresholds & Overlay** | `Inline = 1 KiB`, `Pack Segment = 64 MiB` (`16–256 MiB` tunable), `Chunk = 1 MiB` (`256 KiB–1 MiB`), `Overlay = Extent Copy-up` default | `1 KiB` redb inline avoids `4.81x–9.55x` space explosion; `1 MiB` chunk hits `59.4K OPS/s` (`1.0x` write amp); `ExtentCopyUp` cuts Frozen-Lower patch writes `512.88x` vs `FullCopyUp`. | [ADR-0009](../.grimoire/adr/0009-freeze-pack-live-image-and-layout-thresholds.md) |
| **Portable Image, GC, Rollback & Remote** | `work.pfs` 64 KiB BLAKE3 Merkle (`O(log N)` Lazy Mount); 5-state GC + `ReaderPin` + Pool Reserves; Rollback `BranchEpoch` `ESTALE`; `OperationId` `Unknown` idempotency | 250 seeded crashes passed with 0 Data-First/GC/Pin violations, `16/16` bitflips caught, `9.19K` random 4K Merkle reads/s (`2.2 ms` cold mount). | [ADR-0010](../.grimoire/adr/0010-freeze-portable-image-recovery-and-remote-contracts.md) |
| **Linux FUSE Crate & Coherence** | **Frozen Crate:** **`fuser`** (`0.19+`)<br>**Default Mode:** `Strict Coherence` (`FOPEN_DIRECT_IO`, `ttl=0`) with opt-in `Balanced` (`250ms` + `inval_inode`) & `ExclusiveMount` (`60s`) | On WSL2 `archlinux`, `fuser` outperformed `fuse3` by `1.71x` on `StrictCoherence` 4K reads (`22.6K` vs `13.2K OPS/s`), `1.69x` on `stat` (`11.3K` vs `6.7K OPS/s`), and `2.42x` on `ExclusiveMount` (`498.3K` vs `205.9K OPS/s`) with no Tokio coupling. All `INV-013`/`INV-029` (`ESTALE`) tests passed; Core `HandleFastPath` retains a `26.1x–87.1x` advantage over Strict FUSE. | [ADR-0011](../.grimoire/adr/0011-freeze-linux-fuse-adapter-and-coherence.md) |
