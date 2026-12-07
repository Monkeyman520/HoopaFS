# Maintenance Engine: 5-State GC, Pack Compaction, Reserves, and Scrub

**Ticket ID:** T0007
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Implement the `MaintenanceEngine`: 5-state `Blob` lifecycle state machine, Hybrid GC, `PackSegmentStore` Compaction with `LocationGeneration` + `ReaderPin`, `StoragePool` Physical Reserves (`Metadata` / `Maintenance` / `Emergency`), bounded cancellable maintenance tasks, and `scrub`.

## Affected Surfaces

- `crates/fs-core/src/maintenance/` (`gc.rs`, `compaction.rs`, `reserves.rs`, `scrub.rs`, `mod.rs`).
- `crates/fs-storage/src/blob/pack.rs` & `crates/fs-storage/src/metadata/` — `LocationGeneration` updates, segment reclamation hooks, and `ReaderPin` tracking.

## Approach

- Enforce `Staged -> Published -> Retired -> Reclaimable -> Deleted` transitions; hold mutex/atomic guard so `Retired -> Reclaimable` never races new reference acquisition, and forbid resurrection once `Reclaimable` (`INV-009`, `INV-022`, [ADR-0004](../../adr/0004-rollback-epoch-revocation-and-gc-safety.md)).
- Collect retention roots across `Active`/`Durable HEAD`, `Snapshot`, `Branch Base`, `Sync Anchor`, open `Handle`s (`T0005`), and active `EphemeralTurnCheckpoint` / maintenance tasks (`T0006`).
- Run `Pack` Compaction by copying live blobs to a fresh segment, verifying checksums, atomically updating `ObjectIndex` `LocationGeneration` (`INV-023`), and deferring physical old-segment unlink/reuse until all active `ReaderPin`s exit.
- Enforce `Metadata Reserve`, `Maintenance Reserve`, and `Emergency Reserve` in `StoragePool` allocation checks so ordinary user writes hit `ENOSPC` before draining reserves, allowing `unlink`, GC, compaction, and crash recovery to progress at `95%–99%` pool fill (`INV-028`).
- Provide bounded, cancellable, resumable execution (`MaintenanceBudget`) and `scrub` verifying metadata/extent/blob integrity.

## Dependencies and Coordination

- **Blocked by:** `T0005`, `T0006` (must respect open handles/`ReaderPin`s and all version/DAG/`SyncAnchor` retention roots).
- **Blocks:** `T0008` (`fs-cli` and SDK expose `gc`, `compact`, `scrub`, and reserve stats).
- **Coordination risks:** Concurrent compaction and `HandleFastPath` reads share `ReaderPin` and `ObjectIndex` `LocationGeneration` contracts; test under multithreaded stress.

## Acceptance

- [x] Hybrid GC reclaims unreachable `Staged` orphans and unreferenced `Retired` blobs while retaining 100% of reachable objects (`INV-009`) and rejecting any `Reclaimable` resurrection (`INV-022`).
- [x] `Pack` Compaction preserves logical `ContentRevision` and byte-identical reads across concurrent `HandleFastPath` readers via `LocationGeneration` + `ReaderPin`, never freeing an old segment while a `ReaderPin` is held (`INV-023`).
- [x] Under `95%–99%` pool capacity pressure (`ENOSPC`), normal user writes fail cleanly while `unlink`, GC, compaction, and recovery continue making forward progress using physical reserves (`INV-028`).
- [x] `scrub` detects intentional metadata/extent mismatches and silent `CRC32C` blob corruption, and maintenance tasks honor cancellation and resume cleanly.

## Out of Scope

- Cross-pool rebalancing, cold tiering to S3/OpenDAL, and `work.pfs` BLAKE3 Merkle verification (`Stage 3`).
