# Stage 1: Embedded Core Kernel (Phase 1 · Wave 1)

**Spec ID:** 0002
**Status:** Implemented
**Date:** 2026-12-07
**Sources:** Architecture Baseline v0.3, [CONSTITUTION.md](../../CONSTITUTION.md), [STAGE-0-REPORT.md](../../docs/STAGE-0-REPORT.md), [CONTEXT.md](../CONTEXT.md), [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)–[ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), and Stage 1 user request + clarification decisions (A1–A4).

## Requirements

### 1. Workspace, Crate Boundaries, Single-Writer Lock, Profiles, and Format Headers
1. **Daemon-Free Embeddable Architecture:** Deliver `fs-core`, `fs-storage`, and `fs-cli` able to run embedded inside any Rust application or via the standalone `fs-cli` without Daemon, HTTP, MCP, or FUSE ([ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)).
2. **Strict Dependency Direction:** `fs-core` MUST define trait contracts (`MetadataStore`, `BlobStore`, `DurabilityDevice`, `FilesystemProvider`, `MaintenanceEngine`) and MUST NOT depend on `redb`, `SQLite`, `OpenDAL`, `Axum`, `rmcp`, `fuser`, or force a `Tokio` runtime on synchronous fast paths (`CONSTITUTION` Art. 1 §2, §5). `fs-storage` implements concrete storage backends; `fs-cli` statically wires `fs-core` and `fs-storage`.
3. **Single-Authoritative Pool Writer:** Opening a persistent `StoragePool` or `LiveImage` MUST acquire an exclusive OS advisory/file lock so concurrent multi-process writers are rejected immediately rather than corrupting state ([ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md)).
4. **Domain Object Separation:** `StoragePool`, `Volume`, `Branch`, `Workspace`, `Session`, `Snapshot`, `Commit`, `EphemeralTurnCheckpoint`, `Blob`, and `Extent` MUST remain distinct types (`CONSTITUTION` Art. 1 §4). CoW write isolation occurs only across independent `Branch` instances.
5. **Filesystem Profiles & Capability Honesty (`CFG-001`, `INV-025`):** Provide named `FilesystemProfile` configurations (`Ephemeral Agent`, `Portable Workspace`, `Durable Storage`, `High-throughput Data`, `Remote Workspace`, `Secure Workspace` capability validation) that inspect backend `Capability` flags upfront and reject mismatched persistence demands (e.g., requesting durable guarantees atop a volatile `Memory` backend) with explicit error rather than silent downgrade ([ADR-0003](../adr/0003-three-state-model-txg-and-data-first-durability.md)).
6. **Format Versioning & Feature Flags (`FMT-001`):** Every persistent on-disk container/log (WAL, Checkpoint, Pack Segment, DualRegion Superblock) MUST encode a versioned header (`magic`, `format_version`, `compat_features`, `incompat_features`, `ro_compat_features`) and reject unknown `incompat_features` on open (`INV-025`, [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md)).

### 2. Managed Provider, In-Process Isolation, Dual-Track Quota, and Handle Fast Path
1. **Managed POSIX-Oriented Operations (`FS-001`–`FS-011`, `FS-012` zero-fill):**
   - `FS-001`–`FS-008`, `FS-010`: file/dir create/unlink/rmdir, read/write/random-offset, `open`/`close`/handles, `stat`/`lookup`/`readdir` (with stable `parent_inode + name` ordering and cookie), `rename`/overwrite (atomic inode-stable rename without descendant full-path rewrite and with directory-cycle rejection), `truncate`/`append` (sparse/EOF extension reads back zero bytes), mode/owner/timestamps, symlinks, `flush`/`fsync`/dir-`fsync`.
   - `FS-009` Deferred (`ENOTSUP`): `link()` MUST explicitly return `ENOTSUP` while retaining `nlink = 1` on inodes ([ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md)); other unsupported operations (e.g., advisory locks, special device nodes) MUST also return `ENOTSUP`.
   - `FS-011` (`INV-008`): Unlinking an open file MUST keep valid reads/writes working via existing handles within the same `BranchEpoch`.
2. **In-Process Security, Namespace & Portability (`INV-011`, `INV-012`, `INV-018`, `INV-021`):**
   - Enforce `Namespace` logical root containment and safe symlink/path traversal resolution (`..` cannot escape workspace root).
   - Enforce `Capability` access policies (`ReadOnly`, `ReadWrite`, capability revocation) on both path operations and open `Handle` operations.
   - Enforce `Portability Profile` (`Native` vs `Portable`) diagnostics for case-insensitive collisions, Windows reserved filenames, and invalid characters without silent overwrite or data loss (`INV-018`).
3. **CoW `DualTrackQuota` (`SEC-007`, `SEC-009`, `ADR-0005`):**
   - `Workspace Logical Quota`: `O(1)` incremental visible logical byte count and inode count per branch/workspace.
   - `Exclusive Write Budget`: newly allocated, un-reclaimed physical `Blob` bytes charged to the writing workspace, isolated from deletions of shared CoW blocks.
   - Enforce bounded dirty buffer memory and bounded concurrent request limits (`SEC-009`).
4. **Handle-Based Fast Data Path & Vectored IO (`IO-001`, `IO-002`, `ADR-0010`):**
   - `open` resolves path, `Namespace` root, and `Capability` once, returning a `Handle` bound to `(VolumeId, BranchId, BranchEpoch, InodeId, Generation, Capabilities)`.
   - Fast path exposes `read_at`, `write_at`, `read_into`, `batch_stat`, and Vectored IO (`readv`, `writev` using `bytes::Bytes`).
   - Uncached reads MUST use segment/blob range reads (`read_blob_range`) combined with a bounded `L1 ImmutableBlobCache` and shared branch `DirtyBuffer` coherence (supporting single-Core multi-session `INV-013`), while checking `BranchEpoch`, capability revocation, and `DualTrackQuota` on every handle call (`INV-021`, `INV-029`).

### 3. Storage Backends and Frozen Thresholds
1. **Tiered `MetadataStore` (`ADR-0008`, `ADR-0012`):**
   - `Memory` metadata store (explicitly non-durable).
   - `Route D` (`Arc` path-copied persistent B-Tree + sequential `CRC32C` WAL + periodic Checkpoint + per-Pool RAM budget tracking in bytes/inode).
   - `Route C` (`redb` Mutable Head + Snapshot Index + bounded snapshot-chain flattening).
   - Selected statically per `StoragePool` / `FilesystemProfile` (online D↔C migration deferred).
2. **Data & Live Image Backends (`ADR-0009`, `ADR-0012`):**
   - `MemoryBlobStore` (explicitly non-durable).
   - `PackSegmentStore` (`ST-011`, P0 primary local persistent backend): append-only immutable segments with frozen default `PACK_SEGMENT_SIZE = 64 MiB` (configurable `16–256 MiB`), cached read handles, and `read_blob_range`.
   - `LocalDirBlobStore` (`ST-004`): debug/comparison backend (one host file per blob).
   - `DualRegionContainer` (`work.img`, primary Live Image): crash-safe double-buffered Region A superblock/metadata index (`CRC32C`-verified) + Region B sequential append-only blob region.
   - `redb` Single-File (`ST-005`, secondary Live Image): shared-transaction-domain single-file store enforcing `INLINE_THRESHOLD = 1 KiB` default and **`16 KiB` hard ceiling** (configurations `> 16 KiB` rejected upfront).
3. **File Layout Engine (`ADR-0009`):**
   - Decouple logical `Extent` layout (`Inline` / `Pack` / `Chunk`) from physical allocation (`LocationGeneration`).
   - Frozen constants: `INLINE_THRESHOLD = 1 KiB` (`16 KiB` max), `DEFAULT_CHUNK_SIZE = 1 MiB` (`256 KiB–1 MiB` tunable).

### 4. Transactions, Three-State Model, TXG, and Idempotency
1. **Three-State & Identity Separation (`ARC-001`, `ADR-0003`):**
   - Separate `ActiveState` (`Runtime Revision` per branch), `DurableState` (`Durable Revision` recoverable prefix), and `PublishedState` (`Commit ID` immutable DAG node).
   - Separate `InodeId`/`Generation`, `ContentRevision`, `LocationGeneration`, and cross-device `LogicalLineageId`.
2. **TXG & Persistence Ordering (`TX-001`, `INV-003`, `INV-010`, `INV-020`):**
   - `POSIX Writeback + Explicit Fsync` via `TransactionGroup` (`Open -> Quiescing -> Syncing -> Committed/Failed -> Retired`) and Group Commit.
   - `fsync` / `fdatasync` guarantees all previously accepted branch writes and dependencies reach durable storage before returning (`INV-020`).
   - External stores (`Pack`, `LocalDir`) MUST enforce `Data-First, Metadata-Second`: allocate non-reusable `BlobId` under `Staged` protection, flush blob data and parent directory metadata, then commit metadata atomically (`INV-003`). `redb` single-file (`ST-005`) MAY use `Shared Transaction Domain` atomic commit.
3. **Bounded `MutationPlan` & `Unknown` Idempotency (`TX-002`, `INV-004`, `INV-024`):**
   - Parallel prepare + fine-grained optimistic validation (read set, non-existent dentry predicate, empty-dir rmdir, rename ancestor-cycle check) + short commit under single Pool writer.
   - Commit outcomes distinguish `Committed`, `Aborted`, `Conflict`, and `Unknown`. Querying `Unknown` by `OperationId` (with payload digest check) resolves authoritative commit status without duplicating non-idempotent mutations (`INV-024`).

### 5. Versioning, Epoch Rollback, and AI Agent Primitives
1. **Commit DAG, Branch, Snapshot, CoW Clone (`VER-001`–`VER-007`, `SYN-001`–`SYN-002`):**
   - Multi-parent `Commit DAG`, immutable durable `Snapshot` (except volatile memory pools, `INV-005`, `INV-019`), independent CoW `Branch` (`INV-006`), `Clone` from `Snapshot`, and retention roots (`Active`/`Durable HEAD`, `Snapshot`, `Branch Base`, `Sync Anchor`, active handles, active maintenance tasks).
2. **Atomic Rollback & `BranchEpoch` Revocation (`VER-004`, `INV-029`, `ADR-0004`):**
   - `Rollback` atomically resets `Branch` `HEAD` to target `Commit`, increments monotonic `BranchEpoch`, discards unpersisted branch dirty buffers, and triggers registered cache invalidation hooks.
   - Every subsequent `read`, `write`, or `flush` using an open `Handle` carrying a prior `BranchEpoch` MUST fail with `ESTALE`.
3. **Three P0 AI Agent Primitives (`ADR-0005`):**
   - `VER-013` (`EphemeralTurnCheckpoint`): lightweight in-memory/unflushed-WAL checkpoint bypassing `fsync` for millisecond rollback and optional promotion to durable `Snapshot`, explicitly documented and typed as non-durable across power loss.
   - `FS-017` (`apply_batch`): single-transaction multi-file atomic write/patch/rename/delete satisfying all-or-nothing atomicity on any failure, quota breach, or conflict (`INV-030`).
   - `EVT-001` (`watch_commits`): bounded per-`Branch` ordered commit change feed returning `Resync Required` when cursor expires or `Rollback` occurs (`INV-027`).

### 6. Maintenance Engine (5-State GC, Pack Compaction, Reserves, Scrub)
1. **5-State `Blob` Machine (`GC-001`, `INV-009`, `INV-022`, `ADR-0004`):**
   - `Staged -> Published -> Retired -> Reclaimable -> Deleted`.
   - `Retired -> Reclaimable` MUST be mutually exclusive with acquiring new references; `Reclaimable` blobs MUST never be resurrected.
2. **Pack Compaction & `ReaderPin` (`INV-023`):**
   - Compaction writes live blobs to a new segment, verifies contents, atomically flips `LocationGeneration` in `ObjectIndex`, and holds old segment physical space non-reusable until all prior `ReaderPin` guards exit.
3. **Physical Space Reserves (`GC-002`, `INV-028`):**
   - Persistent pools enforce `Metadata Reserve`, `Maintenance Reserve`, and `Emergency Reserve` unreachable by normal user writes so `unlink`, GC, compaction, and crash recovery continue making progress at `95%–99%` capacity near `ENOSPC`.
4. **Bounded Maintenance & Scrub:**
   - GC, Pack Compaction, and `scrub` (metadata/dentry/extent/blob integrity check) run via bounded, cancellable, resumable tasks without per-workspace thread pools (`CONSTITUTION` Art. 1 §5).

### 7. Rust Native API, Embedded `fs-cli`, and Stage 1 `INV` Exit Gate
1. **Rust Native API (`fs-core` + `fs-storage`):** Clean builder/facade for opening/creating Pools & `LiveImage`s, creating `Volume`/`Branch`/`Workspace`/`Session`, performing L1/L2/L4 FS/version/agent operations, and running maintenance.
2. **Embedded `fs-cli`:** Daemon-free CLI (`pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub`, `--json`) wired directly to `fs-core` + `fs-storage`, surfacing clear errors on exclusive-lock conflict or `ESTALE`/`ENOTSUP`/`ENOSPC`.
3. **Stage 1 `INV` Exit Gate (`ADR-0012`):** Mandatory property + concurrency + seeded fault-injection pass over `INV-001..006`, `INV-008..012`, single-Core multi-session `INV-013`, `INV-018` portability diagnostics, `INV-019..025`, and `INV-027..030` across all Stage 1 backends (`Memory`, `Route D + Pack`, `Route C + Pack`, `DualRegionContainer`, `redb ST-005`, `LocalDir`).

## Solution

Organize the root Cargo workspace (`crates/fs-core`, `crates/fs-storage`, `crates/fs-cli`) with `fs-core` owning the domain model, VFS/Namespace/Capability/Quota gates, Layout Engine, Handle Fast Path, TXG Coordinator, Commit DAG, and Maintenance state machines, while `fs-storage` implements the frozen metadata engines (`Memory`, `Route D`, `Route C`), data backends (`Memory`, `PackSegmentStore`, `LocalDir`), Live Images (`DualRegionContainer`, `redb` `ST-005`), OS exclusive lock, and a deterministic `FaultInjectingDevice` test wrapper. `fs-cli` statically assembles both crates into an embeddable command-line tool.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| `MetadataStore` | `TxgCoordinator` / `VersionEngine` / `MaintenanceEngine` -> `fs-storage` (`Memory` / `Route D` / `Route C`) | Bounded `MutationPlan`, `BranchId`, `SnapshotId`, `OperationId`, range-scan cookie | Atomic `CommitResult` (`Committed`/`Aborted`/`Conflict`/`Unknown`), `OperationId` status lookup, point/range reads, WAL/Checkpoint durability, RAM telemetry |
| `BlobStore` | `LayoutEngine` / `HandleFastPath` / `MaintenanceEngine` -> `fs-storage` (`Memory` / `Pack` / `LocalDir` / `DualRegion` / `redb`) | Non-reusable `BlobId`, `Staged` registration, `(offset, len)` range request, `ReaderPin` guard, reserve class | `Data-First` durable blob writes, `read_blob_range`, `LocationGeneration` relocation, reserve-aware `ENOSPC` enforcement |
| `DurabilityDevice` | `fs-storage` engines -> Host OS Files / `FaultInjectingDevice` | Byte writes, `sync_data` / `sync_all` / dir-sync barriers, fault seed/profile | `FMT-001` checked I/O, deterministic crash/torn-write/reorder/`ENOSPC`/bit-flip injection in tests |
| `FilesystemProvider` | `VfsSession` -> `ManagedProvider` | `Workspace` context (`Namespace` root, `Capability`, `DualTrackQuota`, `PortabilityProfile`) | POSIX-oriented ops (`FS-001..011`), `ENOTSUP` for `link()`/`FS-009`, `FS-017` `apply_batch`, handle opening |
| `HandleFastPath` | SDK / CLI -> `ActiveState` / `DirtyBuffer` / `L1 ImmutableBlobCache` / `BlobStore` | Open `Handle` (`Inode`, `BranchEpoch`, `Generation`, `Capability`), offset, `bytes::Bytes` iovecs | Bounds/Epoch/Capability/Quota-checked `read_at`/`write_at`/`read_into`/`readv`/`writev`/`batch_stat`, `ESTALE` on epoch mismatch |
| `TxgCoordinator` | Concurrent callers -> `MetadataStore` + `BlobStore` | `MutationPlan`, `OperationId`, durability mode (`Writeback` / `FsyncBarrier` / `Snapshot`) | Parallel prepare, fine-grained optimistic validation, Group Commit, monotonic `DurableState` prefix |
| `MaintenanceEngine` | `StoragePool` scheduler / CLI -> `MetadataStore` + `BlobStore` | Retention roots (`HEAD`, `Snapshot`, `BranchBase`, `SyncAnchor`, active `ReaderPin`s), cancellation token, work budget | 5-state GC transitions, `Pack` compaction (`LocationGeneration` + `ReaderPin`), `scrub` integrity report |
| `CliWiring` | `fs-cli` -> `fs-core` + `fs-storage` | CLI arguments, `--json` flag, `FilesystemProfile`, pool/image path | Exclusive `PoolLock` acquisition, static backend assembly, structured exit codes and JSON output |

## End-to-End Tests

### 1. Managed POSIX Semantics, `ENOTSUP`, and Same-Epoch Open-Unlinked (`INV-001`, `002`, `008`)
- **Given:** An embedded `StoragePool` with `ManagedProvider` on a `Branch`.
- **When:** Creating nested files/dirs, reading/writing at arbitrary offsets, truncating past EOF, renaming across directories with overwrite and attempted directory-cycle rename, calling `link()`, and unlinking a file while an open `Handle` remains active in the same `BranchEpoch`.
- **Then:** All `FS-001`–`FS-010` ops succeed, extended regions read back zero bytes, directory-cycle rename fails cleanly, `link()` returns `ENOTSUP` (`nlink == 1`), and the open-unlinked `Handle` continues reading/writing until closed (`INV-008`).

### 2. Handle Fast Path, Vectored IO, Isolation, and Dual-Track Quota (`INV-011`, `012`, `013`, `018`, `021`)
- **Given:** Two `Session`s on one Core (`Workspace` with `Namespace` root, read-only vs read-write `Capability`, `Portable` profile, and tight `Workspace Logical Quota` + `Exclusive Write Budget`).
- **When:** Traversing `../` or symlink escapes, creating Windows-reserved/case-colliding names, reading/writing via `readv`/`writev` (`bytes::Bytes`) and `read_at`/`write_at` on open handles, and exceeding either logical or exclusive physical budget after deleting shared CoW files.
- **Then:** Path/symlink escapes fail (`INV-012`), `Portable` collisions emit diagnostics without silent overwrite (`INV-018`), read-only/revoked handles reject writes (`INV-011`, `INV-021`), Session 2 immediately observes Session 1 writes (`INV-013`), and CoW quota tracks logical vs exclusive physical bytes accurately without drift.

### 3. Tiered Metadata (`Memory` / `Route D` / `Route C`), `FMT-001`, and Exclusive Pool Lock (`INV-025`)
- **Given:** Pools configured statically with `Memory`, `Route D` (WAL + Checkpoint), and `Route C` (`redb`), plus a `Durable` profile applied to `Memory` and an on-disk image stamped with an unknown `incompat_features` bit.
- **When:** Opening each pool, attempting a second concurrent process open on the same persistent pool, reopening `Route D` and `Route C` after clean/unclean close, and opening the `Memory` pool with `Durable` requirement or unknown `incompat` flag.
- **Then:** `Memory` + `Durable` and unknown `incompat` opens fail upfront (`INV-025`), concurrent writer open fails on the exclusive lock, and both `Route D` and `Route C` reopen with intact metadata and bounded snapshot-chain read depth.

### 4. Pack Storage, `DualRegionContainer` & `redb ST-005` Live Images (`INV-003`, `010`, `020`)
- **Given:** Pools backed by `PackSegmentStore` (`64 MiB`), `LocalDirBlobStore`, `DualRegionContainer` (`work.img`), and `redb` (`ST-005` with `1 KiB` default and attempted `32 KiB` inline config).
- **When:** Writing inline (`<= 1 KiB`) and multi-chunk (`> 1 MiB`) files, calling `fsync`, and injecting crashes before vs after metadata commit via `FaultInjectingDevice`.
- **Then:** `> 16 KiB` inline on `redb` `ST-005` is rejected; `DualRegionContainer` recovers via double-buffered Region A superblock; `Pack` crash before metadata commit leaves zero dangling extent pointers (`INV-003`) while `fsync`-acknowledged writes survive power loss (`INV-010`, `INV-020`).

### 5. TXG Barriers, Fine-Grained Conflicts, and `Unknown` `OperationId` Idempotency (`INV-004`, `024`)
- **Given:** Concurrent workers submitting non-conflicting disjoint file mutations alongside conflicting `rmdir`/`rename` `MutationPlan`s and simulated dropped commit responses (`Unknown`).
- **When:** Processing parallel prepare + Group Commit and querying `Unknown` commits by `OperationId` (including a mismatched payload digest probe).
- **Then:** Disjoint mutations batch-commit without spurious `HEAD` conflicts, conflicting mutations abort cleanly (`INV-004`), matching `OperationId` status lookup resolves `Committed` without duplicate execution (`INV-024`), and reused `OperationId` with a different payload digest is rejected.

### 6. Commit DAG, Snapshot, Branch, CoW Clone, and Epoch `ESTALE` Rollback (`INV-005`, `006`, `019`, `029`)
- **Given:** A `Volume` with a `Snapshot`, a CoW-cloned child `Branch`, active dirty buffers, and an open `Handle` on the branch.
- **When:** Modifying files on the child branch, executing `Rollback` to an earlier `Commit`, and performing subsequent `read_at`/`write_at`/`flush` on the pre-rollback `Handle` as well as reading the `Snapshot`.
- **Then:** Parent `Snapshot` remains byte-identical (`INV-005`, `INV-019`), sibling branches are unaffected (`INV-006`), `Rollback` increments `BranchEpoch` and discards dirty buffers, and every old-`Epoch` `Handle` operation returns `ESTALE` (`INV-029`).

### 7. AI Agent Primitives: `VER-013`, `FS-017`, and `EVT-001` (`INV-027`, `030`)
- **Given:** A `Branch` running an agent workflow with dirty/unflushed state.
- **When:** Creating an `EphemeralTurnCheckpoint`, mutating files, rolling back (and testing power-loss discard vs `Snapshot` promotion), running `apply_batch` where the last file write breaches quota or conflicts, and polling `watch_commits` before and after a `Rollback`.
- **Then:** Ephemeral rollback restores pre-turn active state without `fsync` (and never claims crash durability unless promoted), failed `apply_batch` leaves zero partial edits (`INV-030`), and `watch_commits` delivers ordered summaries normally and returns `Resync Required` after `Rollback` or cursor eviction (`INV-027`).

### 8. 5-State GC, Pack Compaction `ReaderPin`, `ENOSPC` Reserves, and `fs-cli` (`INV-009`, `022`, `023`, `028`)
- **Given:** A `Pack`-backed `StoragePool` driven to `95%–99%` capacity near `ENOSPC`, with live pinned readers accessing a segment undergoing `Pack` compaction and concurrent attempts to resurrect `Reclaimable` blobs.
- **When:** Triggering `unlink`, Hybrid GC, Pack Compaction, `scrub`, and `fs-cli --json` commands across `pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub`.
- **Then:** Normal user writes hit `ENOSPC` before exhausting reserves while `unlink`, GC, compaction, and recovery still succeed (`INV-028`); live reachable objects are untouched (`INV-009`); `Reclaimable` resurrection is blocked (`INV-022`); old segment space stays pinned until all `ReaderPin` guards drop (`INV-023`); and `fs-cli` commands return accurate structured output.

## Decisions

- **Choice:** Implement `Memory`, `Route D` (`Arc` persistent B-Tree + `CRC32C` WAL + Checkpoint + memory telemetry), and `Route C` (`redb` Mutable Head + Snapshot Index + bounded flattening) selected statically per Pool/Profile, deferring online D↔C Volume migration.
  - **Reason/source:** [ADR-0008](../adr/0008-freeze-tiered-metadata-engine.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), User decision A1.
- **Choice:** Deliver both `DualRegionContainer` (default `work.img`) and `redb` single-file (`ST-005`, `1 KiB` default / `16 KiB` hard ceiling) in Stage 1, alongside `PackSegmentStore` (`64 MiB` default, `16–256 MiB`) and `LocalDir` debug store.
  - **Reason/source:** [ADR-0009](../adr/0009-freeze-pack-live-image-and-layout-thresholds.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), User decision A2.
- **Choice:** Enforce in-process `Workspace`/`Namespace`/`Capability`/`DualTrackQuota` and `Portability Profile` diagnostics directly inside `fs-core` (including `HandleFastPath`), scoping Stage 1 exit gate to `INV-001..006`, `008..012`, single-Core `013`, `018` diagnostics, `019..025`, and `027..030`.
  - **Reason/source:** [ADR-0005](../adr/0005-dual-track-quota-and-agent-primitives.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), User decision A3.
- **Choice (Explicit Low-Risk Assumptions):**
  - Place new production workspace at root `Cargo.toml` (`members = ["crates/fs-core", "crates/fs-storage", "crates/fs-cli"]`, `exclude = ["prototypes"]`) to keep Stage 0 prototypes intact.
  - Enforce `CONSTITUTION` Art. 1 §3 single-writer rule via an exclusive OS file lock per persistent `StoragePool`/`LiveImage`.
  - Use unified `FMT-001` headers (`magic`, `format_version`, `compat`/`incompat`/`ro_compat` feature masks) across WAL, Checkpoint, Pack Segment, and DualRegion Superblock.
  - Structure `fs-cli` subcommands as `pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub` with `--json`.

## Test Plan

- **Unit & Contract Suites (`cargo test`):** Crate-level tests per ticket verifying dependency boundaries (`fs-core` free of `redb`/protocol crates), `MetadataStore` conformance across `Memory`/`Route D`/`Route C`, `BlobStore` conformance across `Memory`/`Pack`/`LocalDir`/`DualRegion`/`redb ST-005`, layout thresholds, TXG/idempotency, Epoch `ESTALE`, and CLI E2E.
- **Property-Based State Machine (`proptest`):** Randomized sequences of POSIX ops, `apply_batch`, `EphemeralTurnCheckpoint`, `Snapshot`, `Branch`, `Rollback`, `Open`/`Unlink`, and `DualTrackQuota` assertions checking `INV-001..006`, `008..012`, `018..021`, `027`, `029`, `030`.
- **Deterministic Seeded Fault Injection (`FaultInjectingDevice`):** Simulated power-loss drops, torn writes, pre-`fsync` write reordering, `ENOSPC` reserve exhaustion, silent bit-flips (detected by `CRC32C` / `scrub`), dropped commit responses (`Unknown` `OperationId`), and concurrent GC/`ReaderPin` compaction races verifying `INV-003`, `004`, `009`, `010`, `020`, `022..025`, `028`.

## Out of Scope

- Cross-protocol adapters (`MCP`, `Linux FUSE`, `HTTP`), Frozen-Lower `Overlay` (`Extent Copy-up`), and `Linux Sandbox` linkage (Stage 2 / Wave 2).
- `PortableImage` (`work.pfs` 64 KiB BLAKE3 Merkle tree, `Lazy Mount`, restore, `INV-014`, `INV-026`, `INV-031`) (Stage 3).
- P1/P2 capabilities: `Hardlink` (`FS-009`), `Passthrough Provider`, `IOPS/bandwidth quota` (`SEC-008`), `Full Encryption` (`SEC-012`/`013`, `INV-017`), `Sync`/`Merge` (`INV-015`, `INV-016`), `S3`/`OpenDAL`, online `Route D <-> Route C` Volume migration, `io_uring`, custom allocators, and distributed consensus (`Raft`/sharding).

## Future Evolution

- **Stage 2 (Wave 2):** `fs-server` (`MCP`/`HTTP`) and `fs-platform` (`Linux FUSE` via `fuser` under `Strict Coherence` + `Linux Sandbox`) consume `fs-core`'s `Workspace`, `BranchEpoch` invalidation hooks, `DualTrackQuota`, and Frozen-Lower `Overlay` seams.
- **Stage 3 (`fs-image`):** Layers `work.pfs` 64 KiB BLAKE3 Merkle tree and `Lazy Mount` atop `Snapshot` and `BlobStore` contracts.
- **Post-Stage-1 Tiering:** Add online hot-to-cold `Volume` spillover from `Route D` to `Route C` using `Route D`'s memory-budget accounting.
