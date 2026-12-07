# Stage 0: Architecture Prototypes and Technology Selection Freeze

**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Ticket folder:** `.grimoire/ticket/0001-stage-0-architecture-prototypes/`

## Overview

This ticket set executes Stage 0 (Phase 0) for HoopaFS (baseline codename UVFS) in two waves before Phase 1 kernel development:
- **Foundation (`T0001`):** `prototypes/` Cargo workspace, shared minimal trait seams (`proto-common`), tiered benchmark harness (CI Fast + Decision Tier grouped by durability), and reusable Fault Injection Wrapper.
- **Wave 0A (`T0002`–`T0005`):** High-priority foundational adjudication—4-way metadata comparison (`A`), TXG/Group Commit (`B`), Data Layout/Pack vs Dir/Single-File (`C`), and Crash Recovery/5-state GC/Epoch `ESTALE` Rollback (`F`).
- **Wave 0B (`T0006`–`T0009`):** Parallel upper & boundary verification—Active Workspace/Checkpoint/`apply_batch` (`D`), Handle Fast Path/Vectored IO/WSL2 FUSE (`E`), Portable Image BLAKE3 Merkle/Lazy Mount (`G`), and Remote Simulation/`Unknown` idempotency (`H`).
- **Freeze Gate (`T0010`):** Reproducible report (`docs/STAGE-0-REPORT.md`), technology/threshold freeze per A4 rubric, repository `CONSTITUTION.md`, and final freeze ADRs (`0008+`).

## Delivery Surfaces

- `prototypes/` Cargo workspace (`proto-common` + 8 prototype crates/modules; deleted or archived cleanly once Phase 1 stabilizes, never deployed as business shell).
- `docs/STAGE-0-REPORT.md` and reproducible raw JSON/CSV benchmark & fault-injection artifacts (`T0010`).
- Repository root `CONSTITUTION.md` finalized with empirical Stage 0 baselines (`T0010`).
- `.grimoire/adr/` final freeze ADRs `0008+` (`T0010`).

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | Prototype A implements the shared `MetadataEngine` seam and uses the tiered benchmark harness from `proto-common`. |
| T0001 | T0003 | Prototype B builds on shared IDs/Error types, `MutationPlan`, `MetadataEngine`, and concurrency benchmark harness from `proto-common`. |
| T0001 | T0004 | Prototype C uses `BlobStore`/`BlockDevice`, layout benchmark harness, and durability tagging from `proto-common`. |
| T0001 | T0005 | Prototype F requires the `FaultInjectingStorage` wrapper and `FaultReceipt` framework from `proto-common`. |
| T0004 | T0005 | Prototype F verifies Pack Compaction (`LocationGeneration` + `ReaderPin`) and `ENOSPC` reserve reclamation directly on Prototype C's Pack/Segment layout. |
| T0001 | T0008 | Prototype G uses shared image/block traits and benchmark reporter from `proto-common`. |
| T0001 | T0009 | Prototype H uses `MutationPlan`, `OperationId`, and latency/failure harness utilities from `proto-common`. |
| T0002 | T0006 | Prototype D executes Lazy Fork, `EphemeralTurnCheckpoint`, `apply_batch`, and `watch_commits` atop Prototype A's metadata engine semantics. |
| T0003 | T0006 | Prototype D relies on Prototype B's `TxgCoordinator` / atomic `apply_batch` commit and `Checkpoint` promotion barriers. |
| T0004 | T0007 | Prototype E's Handle Fast Path and Vectored IO read/write extents and dirty buffers backed by Prototype C's layout engine. |
| T0005 | T0007 | Prototype E must enforce `BranchEpoch` `ESTALE` revocation and FUSE invalidation hooks proven by Prototype F. |
| T0004 | T0008 | Prototype G's Writable Managed Overlay over `work.pfs` layers onto Prototype C's `Overlay` / Extent layout contracts. |
| T0003 | T0009 | Prototype H drives bounded `MutationPlan` + `OperationId` idempotency through Prototype B's transaction/conflict semantics. |
| T0002, T0003, T0004, T0005, T0006, T0007, T0008, T0009 | T0010 | Freeze Gate requires complete Wave 0A and Wave 0B raw benchmark/fault evidence before locking engines, thresholds, `CONSTITUTION.md`, and final ADRs. |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0002–T0009 | Shared `prototypes/Cargo.toml` workspace member list | `T0001` initializes workspace layout; each subsequent ticket adds only its own member crate path without modifying sibling crate definitions. |
| T0002–T0009 | Breaking changes to `proto-common` trait signatures | Freeze core trait signatures in `T0001`; any backward-incompatible trait adjustment discovered in Wave 0A must land before Wave 0B (`T0006`–`T0009`) begins. |
| T0007, T0010 | Windows-native vs WSL2 Linux FUSE execution split | Gate `fuser`/`fuse3` behind `#[cfg(target_os = "linux")]` in `T0007`; record both Windows and WSL2 `archlinux` environment specs separately in `T0010`. |

## Recommended Order

1. **Foundation:** `T0001`
2. **Wave 0A (parallelizable after `T0001`, noting `T0005` finishes after `T0004`):** `T0002`, `T0003`, `T0004` in parallel -> `T0005`
3. **Wave 0B (parallelizable once Wave 0A producers complete):** `T0006`, `T0007`, `T0008`, `T0009`
4. **Freeze Gate:** `T0010`

## Ticket Index

| Ticket | File | Outcome |
| --- | --- | --- |
| T0001 | [T0001-stage-0-workspace-harness-and-fault-wrapper.md](./T0001-stage-0-workspace-harness-and-fault-wrapper.md) | `prototypes/` Cargo workspace, `proto-common` seams, tiered benchmark harness, and Fault Injection Wrapper |
| T0002 | [T0002-proto-a-four-way-metadata-engine.md](./T0002-proto-a-four-way-metadata-engine.md) | Prototype A: 4-way metadata engine comparison (MVCC / CoW Tree / Mutable Head / Memory Tree + WAL) |
| T0003 | [T0003-proto-b-txg-concurrency-and-group-commit.md](./T0003-proto-b-txg-concurrency-and-group-commit.md) | Prototype B: Single Pool Writer, parallel prepare, Group Commit, TXG & `fsync` barrier |
| T0004 | [T0004-proto-c-data-layout-pack-and-single-file.md](./T0004-proto-c-data-layout-pack-and-single-file.md) | Prototype C: Pack vs Directory (100K small files), `redb` inline vs Dual-Region Live Image, Extent Copy-up |
| T0005 | [T0005-proto-f-crash-recovery-gc-and-epoch-rollback.md](./T0005-proto-f-crash-recovery-gc-and-epoch-rollback.md) | Prototype F: Fault-injected recovery, 5-state GC, `LocationGeneration`/`ReaderPin`, `ENOSPC` reserves, `ESTALE` Rollback |
| T0006 | [T0006-proto-d-active-workspace-checkpoints-and-batch.md](./T0006-proto-d-active-workspace-checkpoints-and-batch.md) | Prototype D: Lazy Fork, `EphemeralTurnCheckpoint`, `apply_batch`, `watch_commits`, and `DualTrackQuota` |
| T0007 | [T0007-proto-e-handle-fast-path-vectored-io-and-fuse.md](./T0007-proto-e-handle-fast-path-vectored-io-and-fuse.md) | Prototype E: Handle Fast Path, Vectored IO (`readv`/`writev`), and WSL2 Linux FUSE coherence comparison |
| T0008 | [T0008-proto-g-portable-image-blake3-merkle-lazy-mount.md](./T0008-proto-g-portable-image-blake3-merkle-lazy-mount.md) | Prototype G: Portable Image (`work.pfs`), 64 KiB BLAKE3 Merkle verification, Lazy Mount, Overlay & `.git` restore |
| T0009 | [T0009-proto-h-remote-simulation-and-idempotency.md](./T0009-proto-h-remote-simulation-and-idempotency.md) | Prototype H: Remote latency/caps simulation, `Unknown` `OperationId` idempotency, and lease fencing |
| T0010 | [T0010-stage-0-report-tech-freeze-constitution-and-adrs.md](./T0010-stage-0-report-tech-freeze-constitution-and-adrs.md) | Stage 0 Freeze Gate: Reproducible benchmark/fault report, selection freeze, `CONSTITUTION.md`, and final ADRs |
