# Version Engine, Epoch `ESTALE` Rollback, and AI Agent Primitives

**Ticket ID:** T0006
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Implement the `VersionEngine` (`Commit DAG`, `Snapshot`, `Branch`, CoW `Clone`, retention roots incl. `Sync Anchor`), atomic `Rollback` with monotonic `BranchEpoch` `ESTALE` revocation, and the three P0 AI Agent primitives (`VER-013` `EphemeralTurnCheckpoint`, `FS-017` `apply_batch`, `EVT-001` `watch_commits`).

## Affected Surfaces

- `crates/fs-core/src/version/` (`dag.rs`, `snapshot.rs`, `branch.rs`, `checkpoint.rs`, `change_feed.rs`, `mod.rs`).
- `crates/fs-core/src/provider/batch.rs` — `FS-017` `apply_batch` multi-file atomic batch execution.
- `crates/fs-core/src/io/` — `BranchEpoch` validation & cache invalidation hook integration.

## Approach

- Maintain multi-parent `Commit DAG` (`CommitId`, parents, `LogicalLineageId`), immutable durable `Snapshot` (`INV-005`, `INV-019` — except non-durable memory pools), and independent CoW `Branch` views (`INV-006`).
- Enforce `BranchEpoch` forced revocation on `Rollback`: atomically switch `Branch` `HEAD`, increment `BranchEpoch`, discard unpersisted dirty buffers for that branch, trigger invalidation listeners (future FUSE `Notifier` hook), and reject every subsequent `read`/`write`/`flush` on stale-epoch handles with `ESTALE` (`INV-029`, [ADR-0004](../../adr/0004-rollback-epoch-revocation-and-gc-safety.md)).
- **`VER-013` (`EphemeralTurnCheckpoint`):** Capture in-memory/unflushed-WAL `ActiveState` position without `fsync` for sub-ms rollback or explicit promotion to durable `Snapshot`; mark non-durability clearly in type/API docs.
- **`FS-017` (`apply_batch`):** Compile multi-file write/patch/rename/delete ops into one `MutationPlan` with pre-validated `Namespace`/`Capability`/`DualTrackQuota`; rollback all mutations on any sub-op error or conflict (`INV-030`).
- **`EVT-001` (`watch_commits`):** Maintain bounded ordered `ChangeFeed` per `Branch`; return `ResyncRequired` if cursor falls outside retention window or crosses a `Rollback` (`INV-027`).

## Dependencies and Coordination

- **Blocked by:** `T0005` (operates over `ManagedProvider` inodes/extents, `Handle`, `DirtyBuffer`, and `DualTrackQuota`).
- **Blocks:** `T0007`, `T0008` (GC needs retention roots from DAG/Snapshots/`SyncAnchor`; SDK & CLI expose all version and agent primitives).
- **Coordination risks:** Expose read-only retention-root enumeration cleanly for `T0007` GC scanning.

## Acceptance

- [x] `Snapshot` immutability (`INV-005`, `INV-019`) and CoW `Branch` write isolation (`INV-006`) hold across nested branches and `Clone`.
- [x] `Rollback` atomically switches `HEAD`, increments `BranchEpoch`, discards dirty buffers, invokes invalidation callbacks, and causes 100% of prior open handles to return `ESTALE` on `read`/`write`/`flush` (`INV-029`).
- [x] `VER-013` `EphemeralTurnCheckpoint` rolls back active state without `fsync`, promotes cleanly to durable `Snapshot`, and discards cleanly on simulated crash.
- [x] `FS-017` `apply_batch` executes multi-file write/patch/rename/delete atomically and leaves zero partial changes on mid-batch quota/conflict/error (`INV-030`).
- [x] `EVT-001` `watch_commits` returns ordered commit summaries and emits `ResyncRequired` after `Rollback` or bounded buffer eviction (`INV-027`).

## Out of Scope

- Three-way `Merge` (`VER-010`/`011`), `Diff` (`VER-008`), automatic retention policies (`VER-009`), and cross-device sync (`SYN-003..011`).
