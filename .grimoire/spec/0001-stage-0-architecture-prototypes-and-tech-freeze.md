# Stage 0: Architecture Prototypes and Technology Selection Freeze (Phase 0)

**Spec ID:** 0001
**Status:** Implemented
**Date:** 2026-12-07
**Sources:** User Stage 0 request (2026-12-07); UVFS Architecture Baseline v0.3 & v0.2 reference; UVFS CONSTITUTION baseline; [CONTEXT.md](../CONTEXT.md); [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)–[ADR-0007](../adr/0007-stage-0-evaluation-and-freeze-governance.md); User clarification decisions A1–A5.

## Requirements

### 1. Stage 0 Engineering and Governance Constraints

1. **Prototype Isolation (No Business Shell):** All Stage 0 code resides in a dedicated `prototypes/` Cargo workspace (`rustc 1.96.1` / `cargo 1.96.1`). Prototypes MUST validate core algorithms, layouts, concurrency, and failure semantics without building `fs-server` HTTP/MCP/CLI shells or premature Phase 1 production crates.
2. **Dependency & Layer Discipline:** Prototype traits (`MetadataEngine`, `BlobStore`, `BlockDevice`, `HandleIo`) MUST mirror the intended `fs-core` boundary without leaking `redb` or `SQLite` transaction handles into VFS, image, or remote-simulation callers ([ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)).
3. **Fairness & No Unverified Claims:** No absolute OPS or throughput targets may be assumed or claimed prior to Stage 0 execution. Every benchmark MUST group results strictly by durability level (`Volatile`, `Writeback`, `Durable`) and never compare weak-durability configurations against strong-durability baselines ([ADR-0007](../adr/0007-stage-0-evaluation-and-freeze-governance.md)).
4. **Two-Wave Gate:**
   - **Wave 0A (Foundational Decision Gate):** Prototypes `A`, `B`, `C`, and `F` MUST run and satisfy their invariant and benchmark criteria first so metadata indexing, transaction/TXG barriers, data layout, and crash-recovery/GC contracts are empirically established.
   - **Wave 0B (Upper & Boundary Gate):** Prototypes `D`, `E`, `G`, and `H` execute in parallel atop the Wave 0A interfaces and contracts.
   - **Freeze Gate:** Consolidates Wave 0A + 0B artifacts into a reproducible report, locks technology/threshold selections, completes repository `CONSTITUTION.md`, and publishes final freeze ADRs.

### 2. Stage 0A Requirements (High-Priority Foundational Decisions)

#### 2.1 Prototype A — Four-Way Metadata Engine Comparison (`MD-001`)
1. Implement all four candidate metadata architectures behind a shared minimal transactional KV/index trait:
   - **Route A (`Logical MVCC`):** Branch-local revision + fixed Base snapshot + tombstones on `Memory`, `redb`, and `SQLite` (with `NORMAL` vs `FULL` WAL explicitly separated).
   - **Route B (`Persistent CoW Tree`):** Immutable persistent tree nodes with atomic root publication on `Memory` and `redb` (measuring double-CoW write amplification).
   - **Route C (`Mutable Head + Snapshot Index`):** Direct mutable current head lookup plus pre-mutation preservation of snapshot-referenced history on `Memory` and `redb`.
   - **Route D (`In-Memory Persistent Tree + Sequential WAL`):** `Arc` path-copied in-memory B-Tree/HAMT + binary-framed append-only WAL (`CRC32C`) + periodic Checkpoint.
2. Enforce identical filesystem metadata invariants across all four candidates: valid dentry targets valid inode (`INV-001`), no conflicting names in a logical directory (`INV-002`), failed transactions leave zero partial state (`INV-004`), immutable snapshots (`INV-005`, `INV-019`), and branch write isolation (`INV-006`).
3. Measure and report across **CI Fast Tier** (1K–10K files, 100 snapshots/workspaces) and **Decision Tier** (100K–1M metadata entries, branch depth `1 / 4 / 16 / 64`):
   - Point lookup, range scan (`readdir` with stable cookie), create, unlink, rename OPS and `P50 / P95 / P99 / P999` latencies.
   - Read amplification across branch depths `1..64`.
   - Metadata and database page write amplification and space amplification.
   - Memory footprint per inode and per active branch/workspace.
   - Snapshot/clone creation latency and crash-recovery/WAL-replay time.

#### 2.2 Prototype B — Transaction Group, Parallel Prepare & Concurrency (`TX-001`, `TX-002`)
1. Implement a single authoritative `StoragePool` Writer paired with parallel worker preparation (`Parallel Prepare + Optimistic Validation + Short Commit + Group Commit`).
2. Conflict detection MUST validate fine-grained read sets and structural predicates (non-existent dentry checks, `rmdir` empty-directory predicate, `rename` ancestor-cycle prevention) and MUST NOT abort non-conflicting concurrent file operations solely because `Branch HEAD` advanced.
3. Subsequent operations sharing a `Group Commit` batch MUST observe prior committed changes in the same batch.
4. Implement the TXG state machine (`Open -> Quiescing -> Syncing -> Committed / Failed -> Retired`) with explicit `fsync` barrier semantics: `fsync` covers all prior accepted writes and dependencies on that branch, never reports success ahead of durable dependency completion (`INV-020`), and failed groups block dependent successor groups until safely retried.
5. Enforce per-workspace fairness throttling so one heavy writer cannot starve the Pool Writer or other workspaces (`SEC-009`), and report throughput, `P99`, queue wait time, and conflict/retry rates across `1 / 4 / 16 / 64` concurrent workers.

#### 2.3 Prototype C — Data Layout, Pack vs Directory & Single-File Live Image (`ST-015`, `IO-002`)
1. Implement decoupled `File Layout Engine` (`Inline`, `Extent`, `Chunk`, `Extent Copy-up`) and `Physical Allocator / Object Index` (`Blob ID` decoupled from optional BLAKE3 hash).
2. Compare `Log-Structured Pack / Segment` (`ST-011`) against `Local Directory Blob Store` (`ST-004`) on a `100K` small-file workload (plus CI Fast `1K–10K` tier): record host inode count consumed, file open/close syscall count, `fsync` count, write/read throughput, post-delete space reclamation, and Pack compaction temporary-space and `P99` impact.
3. Compare `redb` single-file `LiveImage` across strict inline threshold candidates (`0 / 256 B / 1 KiB / 4 KiB / 16 KiB / 64 KiB`) against a **Lightweight Dual-Region Single-File Container** (metadata page region + append-only blob segment region) under mixed small-file and concurrent build/large-write workloads.
4. Measure candidate sweeps for Chunk size (`64 KiB / 256 KiB / 1 MiB / 4 MiB`), Pack Segment size (`16 MiB / 64 MiB / 256 MiB`), `4 KiB` random overwrite write/extent amplification, and Frozen-Lower `Extent Copy-up` vs `Full Copy-up` on partial overwrites.

#### 2.4 Prototype F — Fault Injection, Recovery, Hybrid GC & Epoch Rollback (`GC-001`, `GC-002`, `VER-004`)
1. Build a reusable `Fault Injection Wrapper` simulating:
   - Power-loss drop of un-fsynced writes.
   - Torn / partial block or WAL frame writes.
   - Out-of-order (reordered) write persistence across blocks/files.
   - `ENOSPC` injection at high fill ratios (`90% / 95% / 99% / 100%`).
   - Silent data-block bit-flips / corruption.
2. Verify `Data-First, Metadata-Second` crash recovery (`INV-003`, `INV-010`, `INV-020`): orphan `Staged` blobs may remain and be reclaimed, while committed durable metadata MUST NEVER reference missing or corrupted data.
3. Verify the 5-state `Blob` machine (`Staged -> Published -> Retired -> Reclaimable -> Deleted`) under concurrent reference acquisition and GC: `Retired -> Reclaimable` is mutually exclusive with acquiring new references, and `Reclaimable` objects MUST NEVER be resurrected (`INV-009`, `INV-022`).
4. Verify Pack Compaction under concurrent readers: new copy written and checksum-verified before atomic `LocationGeneration` switch; old physical segment space MUST NOT be reclaimed or overwritten until all prior `ReaderPin` guards exit (`INV-023`).
5. Verify Pool Physical Reserves (`Metadata Reserve`, `Maintenance Reserve`, `Emergency Reserve`) allow deletion, GC, compaction, and crash recovery to make forward progress even when user data hits `ENOSPC` (`INV-028`).
6. Verify Rollback `BranchEpoch` forced revocation: `Rollback` atomically swaps `HEAD`, increments `Epoch`, discards dirty buffers, fires invalidation hooks, returns `ESTALE` on any subsequent IO via prior-epoch open handles (`INV-029`), and preserves open-unlinked handle access within the same `Epoch` (`INV-008`).

### 3. Stage 0B Requirements (Upper Primitives & Boundary Validation)

#### 3.1 Prototype D — Active Workspace, Checkpoints, `apply_batch` & Dual-Track Quota (`VER-013`, `FS-017`, `EVT-001`, `SEC-007`)
1. Implement Lazy Fork, persistent vs ephemeral workspace lifecycle (`Commit` / `Discard`), `EphemeralTurnCheckpoint` (`VER-013` millisecond rollback without `fsync` + `Promote` to durable `Snapshot`), `apply_batch` (`FS-017`, all-or-nothing single-transaction write/patch/rename/delete satisfying `INV-030`), basic `watch_commits` (`EVT-001`, returning `Resync Required` on cursor expiration/rollback per `INV-027`), and `DualTrackQuota` (`Workspace Logical Quota` + `Exclusive Write Budget`).
2. Benchmark `1K` Agent Fork -> Modify -> Commit/Discard, turn-checkpoint rollback latency, `apply_batch` rollback on mid-batch conflict/quota failure, and per-workspace memory overhead.

#### 3.2 Prototype E — Handle Fast Path, Vectored IO & Linux FUSE Comparison (`IO-001`, `IO-002`, `CACHE-001`)
1. Implement `Handle + Offset` fast data path (`read_at`, `write_at`, `read_into`, `batch_stat`) and Vectored IO (`readv`, `writev` over `bytes::Bytes`) enforcing `BranchEpoch`, capability revocation, `DualTrackQuota`, and shared `Dirty Buffer` visibility (`INV-011`, `INV-012`, `INV-013`, `INV-021`).
2. On Windows (and cross-platform), benchmark Handle Fast Path vs Vectored IO vs path-resolving VFS vs host Native OS file IO (measuring latency, CPU usage, syscall count, and buffer copy bytes).
3. Gate Linux FUSE comparison (`fuser` vs `fuse3`) behind `#[cfg(target_os = "linux")]` and verify `Strict Coherence` (default), `Balanced`, and `Exclusive Mount` modes—including cross-protocol visibility and Rollback `ESTALE` / FUSE invalidation—inside WSL2 / Linux ([ADR-0007](../adr/0007-stage-0-evaluation-and-freeze-governance.md)).

#### 3.3 Prototype G — Portable Image (`work.pfs`), BLAKE3 Merkle Tree & Lazy Mount (`IMG-004`, `IMG-010`, `IMG-016`)
1. Implement `work.pfs` serialization and reader: `Header` (Magic, Format Version, Required/Optional Feature Flags) -> `Manifest` -> `Logical Metadata` -> `Data Segments` -> `BLAKE3 Merkle Tree (64 KiB block granularity) & Random Access Index` -> `Footer / Integrity Root`.
2. Support read-only `Lazy Mount` verifying Header/Manifest/Index on open and verifying random block reads in `O(log N)` via Merkle inclusion proofs without pre-mount full extraction or full-file scanning (`INV-026`, `INV-031`), plus layering a Writable Managed Overlay without mutating the base image.
3. Export and restore multi-repository `.git` trees (`INV-014`), emitting explicit diagnostics for unsupported external dependencies (`worktree`, `alternates`, `LFS`) and platform constraints (`INV-018`).
4. Reject corrupted 64 KiB blocks immediately on read, reject unknown required feature flags, reject path escapes/reference cycles, and bound integer/decompression limits against resource bombs. Report cold-mount latency, first-file read latency, bytes-read amplification ratio, and peak memory.

#### 3.4 Prototype H — Remote Simulation, Transaction Caps & `Unknown` Idempotency (`TX-002`)
1. Implement a Remote-like Simulated Backend modeling configurable network RTT/jitter, transaction byte and duration limits, partial failures, lost commit responses (`Unknown`), lease expiration / server-side fencing, and blob upload failures.
2. Verify bounded `MutationPlan` execution (rejecting unbounded transactions and per-path-component unconditional RPC round-trips), idempotent `OperationId` status lookup on `Unknown` preventing duplicate appends/counters (`INV-024`), fencing rejection of stale-lease writers, and explicit rejection of unsupported `Capability` combinations (`INV-025`).

### 4. Exit / Freeze Gate

Stage 0 exits ONLY when all of the following exist and are verified:
1. **Reproducible Evidence Package:** Structured JSON/CSV raw outputs, reproduction CLI commands, hardware/OS/seed metadata, and a consolidated `docs/STAGE-0-REPORT.md` covering Wave 0A and Wave 0B.
2. **Technology Selection Freeze:** Formal verdict following the A4 rubric (AI Agent / coding workspace priority; tiered/hybrid metadata engine freeze allowed if justified by RAM vs beyond-RAM trade-offs) freezing:
   - Production metadata engine(s) (from Prototype A + B).
   - P0 local data layout (`Pack/Segment` vs `Directory`) and `LiveImage` container (`redb` inline threshold vs Dual-Region), plus `Inline` / `Chunk` / `Pack Segment` thresholds (from Prototype C + F).
   - Handle/Vectored IO pattern & Linux FUSE crate (`fuser` vs `fuse3`) and coherence defaults (from Prototype E).
   - `work.pfs` 64 KiB BLAKE3 Merkle layout validation (from Prototype G).
3. **Repository `CONSTITUTION.md` & Final ADRs:** Complete `CONSTITUTION.md` at repository root incorporating the frozen empirical baselines, and record final freeze ADRs (`0008+`) in `.grimoire/adr/` superseding or finalizing the provisional status of [ADR-0007](../adr/0007-stage-0-evaluation-and-freeze-governance.md).

## Solution

Organize `prototypes/` into a shared foundation crate (`proto-common`) plus eight focused prototype crates/modules aligned to Waves 0A and 0B, all communicating across explicit in-process trait seams so benchmarks, `proptest` suites, and deterministic seeded fault injection run identically across implementations.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| `MetadataEngine` | Harness / Prototype B / D -> Prototype A (Routes A–D) | Bounded read set, predicates, write set, branch/epoch ID, durability tier | Atomic commit (`Committed`/`Aborted`/`Conflict`), snapshot/clone handle, range scan with stable cookie, recovery replay |
| `FaultInjectingStorage` | Prototype C / F / WAL / redb -> Fault Wrapper -> Host/Memory Storage | Block/file write, `fsync`/barrier, sector read, active fault seed/profile | Deterministic power-loss drop, torn write, reorder, `ENOSPC`, bit-flip injection; `FaultReceipt` telemetry |
| `PhysicalAllocator / ObjectIndex` | Prototype C / F / G -> Pack / Dir / Dual-Region Backends | Non-reusable `Blob ID`, `Staged` registration, `ReaderPin` guard, reserve class | Physical `(Segment/Offset, LocationGeneration)`, `Data-First` flush completion, reserve-aware `ENOSPC` enforcement |
| `TxgCoordinator` | Concurrent Workers / Prototype D -> Prototype B -> `MetadataEngine` + `ObjectIndex` | `MutationPlan`, `OperationId`, workspace quota reservation, `fsync` barrier request | Fine-grained conflict validation, intra-batch Group Commit visibility, monotonic `DurableState` prefix, fairness throttling |
| `HandleFastPath` | Benchmark / FUSE Adapter -> Prototype E -> Active State / Dirty Buffer / `DualTrackQuota` | Authorized `Handle` (`Inode`, `BranchEpoch`, capabilities), offset/iovec slices | Bounds/Epoch/Quota-checked `read_at`/`write_at`/`readv`/`writev`, `ESTALE` on stale epoch, FUSE cache invalidation hook |
| `PortableImageReader` | Lazy Mount / Overlay / Conformance -> Prototype G (`work.pfs`) | Image path or byte-range source, requested `(offset, len)` or path | Verified `Header`/`Manifest`/`Index`, `O(log N)` BLAKE3 Merkle-verified block reads, corruption/malformed rejection |
| `RemoteSimBackend` | Prototype H Harness -> `TxgCoordinator` -> Simulated Remote KV/Blob | Bounded `MutationPlan`, `OperationId`, lease token, injected network profile | `Committed`/`Aborted`/`Conflict`/`Unknown`, idempotent status query by `OperationId`, stale-lease fencing rejection |

## End-to-End Tests

### 1. Metadata 4-Way Conformance & Branch-Depth Scaling (Prototype A)
- **Given:** Identical 10K-entry (CI Fast) and 100K-entry (Decision) datasets populated across Routes A, B, C, and D under matching durability modes (`Volatile` vs `Durable`).
- **When:** Creating a chain of 64 nested CoW branches with localized mutations, executing point lookups, `readdir` range scans, snapshots, and simulated crash recovery.
- **Then:** All four routes pass `INV-001/002/004/005/006/019` identically; Route D and B show bounded/zero branch-depth read amplification while Route A/C measure exact amplification, write amplification, RAM, and recovery replay time.

### 2. Concurrent TXG Barrier & Non-Conflicting Batch Throughput (Prototype B)
- **Given:** 16–64 concurrent workers writing to disjoint files on the same `Branch` plus a subset executing concurrent `rmdir` / `rename` structural conflicts.
- **When:** Workers prepare in parallel and submit through the single Pool Writer with `Group Commit` and explicit `fsync` barriers.
- **Then:** Disjoint file writes commit without spurious `Branch HEAD` conflicts, intra-batch reads observe prior writes, structural conflicts abort/retry cleanly (`INV-002`), and `fsync` never completes before dependent data and metadata reach durable state (`INV-020`).

### 3. Pack vs Directory & Single-File Live Image Threshold Sweep (Prototype C)
- **Given:** 100K small files (`0 B`–`64 KiB`), `4 KiB` random-overwrite workloads on larger files, and Frozen-Lower partial overwrites.
- **When:** Executing across `Pack/Segment` (`16/64/256 MiB`) vs `Local Directory`, and across `redb` (`0–64 KiB` inline thresholds) vs Dual-Region Single-File Container.
- **Then:** Benchmarks output comparable metrics showing `Pack` host-inode and `fsync` reductions, `Extent Copy-up` write-amplification savings over `Full Copy-up`, and empirical inline/chunk/segment threshold inflection points.

### 4. Seeded Fault Injection, GC Pin Safety, `ENOSPC` Reserves & `ESTALE` Rollback (Prototype F)
- **Given:** Active writers, concurrent Pack Compaction holding `LocationGeneration` transitions, active `ReaderPin` readers, open handles on unlinked and normal files, and a `StoragePool` pushed to `ENOSPC`.
- **When:** Injecting power-loss write drops, torn writes, write reordering, and silent bit-flips under fixed seeds; triggering `GC` alongside new reference acquisition; and executing `Branch` `Rollback`.
- **Then:** Recovery never exposes dangling pointers (`INV-003`), `Reclaimable` blobs never resurrect (`INV-022`), compacted old segments remain intact until all `ReaderPin` guards drop (`INV-023`), `ENOSPC` still permits delete/GC/recovery via reserves (`INV-028`), same-epoch open-unlinked handles succeed (`INV-008`), and pre-rollback handles return `ESTALE` (`INV-029`).

### 5. AI Agent Turn Checkpoint, `apply_batch`, `watch_commits` & Dual-Track Quota (Prototype D)
- **Given:** A workspace with strict `Workspace Logical Quota` and `Exclusive Write Budget`, an active `watch_commits` cursor, and 1K forked agent branches.
- **When:** Taking an `EphemeralTurnCheckpoint`, running a failing multi-file `apply_batch` (mid-batch quota violation), rolling back to the checkpoint, and running a valid `apply_batch` followed by `Promote` to `Snapshot`.
- **Then:** Failed `apply_batch` leaves zero partial mutations (`INV-030`), checkpoint rollback completes without `fsync` and triggers `Resync Required` on stale watch cursors (`INV-027`), promoted snapshot is durable, and deleting shared CoW files preserves `Exclusive Write Budget` integrity.

### 6. Handle Fast Path, Vectored IO & WSL2 Linux FUSE Coherence (Prototype E)
- **Given:** Open authorized `Handle` instances accessed via `read_at`/`writev` on Windows and via `#[cfg(target_os = "linux")]` FUSE (`Strict Coherence`) in WSL2.
- **When:** Performing vectored reads/writes alongside concurrent Core `DualTrackQuota` limits, capability revocation, and `Branch` `Rollback`.
- **Then:** Handle/Vectored IO avoids per-op path resolution while rejecting revoked capabilities (`INV-021`) and stale-epoch handles (`ESTALE`), and WSL2 FUSE reflects Core updates and invalidations consistently (`INV-013`).

### 7. Portable Image Merkle Bit-Flip Detection & Lazy Mount (Prototype G)
- **Given:** A multi-repository `.git` workspace exported to `work.pfs` with 64 KiB BLAKE3 Merkle tree and a layered Writable Managed Overlay.
- **When:** Mounting via `Lazy Mount`, reading random offsets, flipping 1 byte inside an uncached 64 KiB data block, and supplying malformed/path-escaping test images.
- **Then:** Normal cold mount reads only Header/Manifest/Index and verifies requested blocks in `O(log N)`, the tampered 64 KiB block is immediately rejected (`INV-026`, `INV-031`), malformed/escaping images fail safely, and `.git` workspace restore preserves structure and diagnoses unsupported externals (`INV-014`, `INV-018`).

### 8. Remote Simulation `Unknown` Idempotency & Lease Fencing (Prototype H)
- **Given:** Two writers holding leases under simulated network RTT/jitter and response-loss fault injection.
- **When:** An append `MutationPlan` commits on the simulated server but its response is dropped (`Unknown`), and a second writer attempts a write with an expired lease or unbounded batch.
- **Then:** Retrying via `OperationId` status lookup resolves `Committed` without duplicating the append (`INV-024`), expired-lease writes are fenced, oversized transactions are rejected before dispatch, and unsupported durability requests fail explicitly (`INV-025`).

## Decisions

- **Choice:** Two-wave Stage 0 execution (`0A: A/B/C/F` before `0B: D/E/G/H`), AI-Agent-prioritized tiered metadata freeze rubric, Windows-native + WSL2 Linux FUSE split, and tiered benchmark baselines.
- **Reason/source:** [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), [ADR-0007](../adr/0007-stage-0-evaluation-and-freeze-governance.md), and User clarification decisions A3–A5.
- **Choice:** P0 convergence (`Managed` + Frozen-Lower `Overlay` + `Pack/Segment` primary, deferring `Hardlink`, `Passthrough`, `SEC-008`), Rollback `BranchEpoch` `ESTALE` revocation, `DualTrackQuota`, 64 KiB BLAKE3 Merkle, and P0 Agent primitives (`VER-013`, `FS-017`, `EVT-001`).
- **Reason/source:** [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md)–[ADR-0006](../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md) and Architecture Baseline v0.3.

## Test Plan

1. **Benchmark Tiers:**
   - **CI Fast Tier:** `1K`–`10K` files, `100` workspaces/snapshots, branch depth `1..16`, `1..16` workers, `1 MiB–16 MiB` data — runs quickly on every prototype iteration to catch regressions.
   - **Decision Tier:** `100K` small files (Pack vs Dir), `100K–1M` metadata entries, branch depth `1..64`, `1..64` workers, `64 MiB–256 MiB` segments/images — produces the authoritative freeze evidence against internal baselines and host Native OS FS.
2. **Durability Grouping Matrix:** Every benchmark run tags and separates `Volatile` (Memory / Route D without WAL flush), `Writeback` (buffered / WAL async), and `Durable` (`fsync` / TXG barrier / SQLite `FULL`).
3. **Property & Fault Suites:** `proptest` state-machine tests over `INV-001..031` plus deterministic seeded fault-injection suites verifying every failure mode in Prototype F and H.
4. **Cross-Platform & WSL2 Verification:** Run Windows-native unit/property/fault/benchmark suites via `cargo test` / benchmark runner on `d:\HoopaFS\prototypes`, and run Linux-specific Prototype E FUSE tests/benchmarks (`#[cfg(target_os = "linux")]`) inside WSL2 (`archlinux`).

## Out of Scope

- Implementing Phase 1+ production crates (`fs-core`, `fs-storage`, `fs-server`, `fs-cli`) or HTTP/MCP/CLI business shells.
- Implementing P1/P2 features (`Hardlink FS-009`, `Passthrough Provider`, `IOPS/bandwidth quota SEC-008`, three-way `Merge`, `S3/OpenDAL`, `Raft`/distributed consensus, full image encryption, `io_uring`, custom memory allocators, or lock-free data structures without profiling proof).
- Hard dependencies on installing external third-party filesystems (AgentFS, JuiceFS, OverlayFS) for Stage 0 pass/fail gating.

## Future Evolution

- Upon passing the Stage 0 Exit / Freeze Gate, Phase 1 (`Filesystem Kernel`) will consume the frozen metadata engine(s), Pack/Live Image layouts, threshold constants, `CONSTITUTION.md`, and final freeze ADRs (`0008+`) to implement `fs-core`, `fs-storage`, and `Native API / CLI`.
