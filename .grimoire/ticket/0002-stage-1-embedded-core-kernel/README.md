# Stage 1: Embedded Core Kernel (Phase 1 · Wave 1)

**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Ticket folder:** `.grimoire/ticket/0002-stage-1-embedded-core-kernel/`

## Overview

This ticket set delivers the daemon-free embeddable Rust core library (`fs-core`), storage backends (`fs-storage`), embedded CLI (`fs-cli`), and Stage 1 invariant/fault-injection exit gate for HoopaFS (Phase 1 · Wave 1):
- **Foundation (`T0001`):** Root Cargo workspace (`crates/fs-core`, `crates/fs-storage`, `crates/fs-cli`, excluding `prototypes`), core domain types & errors, `FilesystemProfile` (`CFG-001`), `FMT-001` headers/feature masks, trait seams, exclusive `PoolLock`, and `FaultInjectingDevice`.
- **Storage Engines (`T0002` || `T0003`):** Parallel implementation of tiered `MetadataStore`s (`Memory`, `Route D` `Arc` B-Tree + `CRC32C` WAL + Checkpoint, `Route C` `redb` Mutable Head + bounded flattening) and `BlobStore`/Live Image backends (`Memory`, `Pack/Segment` `64 MiB` default, `LocalDir` debug, `DualRegionContainer`, `redb` `ST-005` `1 KiB`/`16 KiB` cap).
- **Durability & Semantics (`T0004` -> `T0005` -> `T0006`):** Three-state separation + TXG Group Commit + `Data-First` + `Unknown` `OperationId` idempotency (`T0004`), `ManagedProvider` (`FS-001..011`, `ENOTSUP` on `link()`) + `Namespace`/`Capability`/`DualTrackQuota`/`PortabilityProfile` + `HandleFastPath` Vectored IO (`T0005`), and `Commit DAG`/`Snapshot`/`Branch`/CoW `Clone`/Epoch `ESTALE` `Rollback` + AI Agent primitives `VER-013`/`FS-017`/`EVT-001` (`T0006`).
- **Maintenance, Tooling & Exit Gate (`T0007` -> `T0008` -> `T0009`):** 5-state `Blob` GC + `Pack` Compaction (`LocationGeneration` + `ReaderPin`) + Pool Physical Reserves + `scrub` (`T0007`), embedded Rust Native API + `fs-cli` (`T0008`), and full Stage 1 `proptest` + seeded crash/`ENOSPC` fault-injection exit gate (`T0009`).

## Delivery Surfaces

- Root `Cargo.toml` (`members = ["crates/fs-core", "crates/fs-storage", "crates/fs-cli"]`, `exclude = ["prototypes"]`).
- `crates/fs-core/` — Domain model, `FilesystemProfile` (`CFG-001`), `FMT-001` codec traits, `ManagedProvider`, `Namespace`/`Capability`/`DualTrackQuota`/`PortabilityProfile`, `FileLayoutEngine`, `HandleFastPath`, `TxgCoordinator`, `VersionEngine` (`Commit DAG`, `Epoch` `Rollback`, `VER-013`, `FS-017`, `EVT-001`), `MaintenanceEngine`.
- `crates/fs-storage/` — `PoolLock`, `DurabilityDevice` + `FaultInjectingDevice`, `Memory` / `Route D` / `Route C` `MetadataStore`s, `Memory` / `PackSegmentStore` (`ST-011`) / `LocalDir` (`ST-004`) `BlobStore`s, `DualRegionContainer` and `redb` (`ST-005`) Live Images.
- `crates/fs-cli/` — Embedded CLI binary (`pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub`, `--json`).
- `tests/` — Stage 1 conformance, `proptest`, and seeded fault-injection suites (`INV-001..006`, `008..012`, single-Core `013`, `018` diagnostics, `019..025`, `027..030`).

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | `fs-storage` metadata stores implement `fs-core` `MetadataStore`, `FMT-001` headers, `DurabilityDevice`, and `MutationPlan` contracts defined in `T0001`. |
| T0001 | T0003 | `fs-storage` blob stores and Live Images implement `fs-core` `BlobStore`, `FMT-001` headers, `PoolLock`, and reserve contracts defined in `T0001`. |
| T0002, T0003 | T0004 | `TxgCoordinator` orchestrates `Data-First` vs `Shared Transaction Domain` commits across concrete `MetadataStore` and `BlobStore` implementations. |
| T0004 | T0005 | `ManagedProvider` and `HandleFastPath` commit file/directory mutations and dirty buffer flushes through `TxgCoordinator` and `ActiveState`/`DurableState`. |
| T0005 | T0006 | `VersionEngine`, `BranchEpoch` `ESTALE` revocation, `VER-013`, `FS-017`, and `EVT-001` operate atop `ManagedProvider` inodes, handles, `DirtyBuffer`, and `DualTrackQuota`. |
| T0005, T0006 | T0007 | Hybrid GC, `Pack` compaction (`LocationGeneration` + `ReaderPin`), and Pool Reserves must respect open handles (`T0005`) and `Commit DAG`/`Snapshot`/`SyncAnchor` retention roots (`T0006`). |
| T0006, T0007 | T0008 | Embedded SDK facade and `fs-cli` expose all FS, versioning, AI primitive, and maintenance commands wired across `fs-core` and `fs-storage`. |
| T0008 | T0009 | Stage 1 exit gate runs end-to-end property tests and fault-injection campaigns across all backends, Native API, and `fs-cli`. |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0002, T0003 | Parallel edits in `crates/fs-storage` (`Cargo.toml`, `src/lib.rs`) | `T0001` pre-declares `metadata` and `blob` module skeletons in `fs-storage/src/lib.rs`; `T0002` owns `src/metadata/` and `T0003` owns `src/blob/` + `src/live_image/`. |
| T0005, T0006 | Shared `crates/fs-core` handle/buffer state (`BranchEpoch` + `DirtyBuffer`) | `T0005` exposes explicit `epoch` handle field and `DirtyBuffer` flush/discard hook consumed directly by `T0006` `Rollback`. |
| T0006, T0007 | Retention root & `ReaderPin` synchronization | `T0006` exposes read-only retention-root snapshot and `ReaderPin` registry trait methods defined in `T0001` so `T0007` integrates cleanly without circular edits. |

## Recommended Order

1. `T0001` — Workspace, Core Contracts, Profiles & Format Headers
2. Parallel: `T0002` (Tiered Metadata Stores) || `T0003` (Data Backends & Live Images)
3. `T0004` — TXG Durability Engine & Idempotent Commits
4. `T0005` — Managed Provider, Namespace, Dual-Track Quota & Handle Fast Path
5. `T0006` — Version Engine, Epoch `ESTALE` Rollback & AI Primitives
6. `T0007` — Maintenance Engine (5-State GC, Pack Compaction, Reserves & Scrub)
7. `T0008` — Embedded SDK API & `fs-cli`
8. `T0009` — Stage 1 Invariants, Property & Fault-Injection Exit Gate

## Ticket Index

| Ticket | File | Outcome |
| --- | --- | --- |
| T0001 | [T0001-workspace-core-contracts-and-format-headers.md](./T0001-workspace-core-contracts-and-format-headers.md) | Root Cargo workspace, strict dependency seams, `CFG-001` profiles, `FMT-001` headers, `PoolLock`, and `FaultInjectingDevice` |
| T0002 | [T0002-tiered-metadata-stores-memory-routed-routec.md](./T0002-tiered-metadata-stores-memory-routed-routec.md) | `Memory`, `Route D` (`Arc` B-Tree + WAL + Checkpoint), and `Route C` (`redb` Mutable Head + flattening) metadata stores |
| T0003 | [T0003-data-backends-memory-pack-dir-and-live-images.md](./T0003-data-backends-memory-pack-dir-and-live-images.md) | `Memory`, `PackSegmentStore` (`ST-011`), `LocalDir` (`ST-004`), `DualRegionContainer`, and `redb` (`ST-005`) data backends |
| T0004 | [T0004-txg-durability-engine-and-idempotent-commits.md](./T0004-txg-durability-engine-and-idempotent-commits.md) | Three-state separation, TXG + Group Commit + `fsync` barrier, `Data-First`, and `Unknown` `OperationId` idempotency |
| T0005 | [T0005-managed-provider-posix-namespace-quota-and-fast-path.md](./T0005-managed-provider-posix-namespace-quota-and-fast-path.md) | `ManagedProvider` (`FS-001..011`, `ENOTSUP`), `Namespace`/`Capability`/`DualTrackQuota`, `PortabilityProfile`, and `HandleFastPath` |
| T0006 | [T0006-version-engine-epoch-rollback-and-ai-primitives.md](./T0006-version-engine-epoch-rollback-and-ai-primitives.md) | `Commit DAG`, `Snapshot`/`Branch`/`Clone`, Epoch `ESTALE` `Rollback`, `VER-013`, `FS-017`, and `EVT-001` |
| T0007 | [T0007-maintenance-engine-gc-compaction-reserves-and-scrub.md](./T0007-maintenance-engine-gc-compaction-reserves-and-scrub.md) | 5-state GC, `Pack` compaction (`LocationGeneration` + `ReaderPin`), Pool physical reserves, and `scrub` |
| T0008 | [T0008-embedded-sdk-api-and-fs-cli.md](./T0008-embedded-sdk-api-and-fs-cli.md) | Daemon-free embedded Rust SDK facade and `fs-cli` (`pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub`) |
| T0009 | [T0009-stage-1-invariants-property-and-fault-exit-gate.md](./T0009-stage-1-invariants-property-and-fault-exit-gate.md) | Full Stage 1 `proptest` and seeded crash/`ENOSPC` fault-injection exit gate (`INV-001..006`, `008..012`, `013`, `018`, `019..025`, `027..030`) |
