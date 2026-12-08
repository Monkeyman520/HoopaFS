# Bidirectional Sync, Cross-Device Conflict Merge, and Auto-Sync Scheduler

**Ticket ID:** T0006
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 7), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Extend `crates/fs-sync` with `BidirectionalSyncEngine` (`SYN-009`), `LogicalLineageId` / `Commit` DAG LCA divergence detection and cross-device 3-way conflict merging (`SYN-010`, `VER-012`), configurable `ConflictPolicy` (`FailAndStage` default preserving `INV-015`/`INV-016`, `AutoMergeOrStage`, `OursWins`, `TheirsWins`, `DuplicateConflictCopy`), and a bounded `AutoSyncScheduler` (`SYN-011`) triggered by intervals or `ChangeFeedHub`.

## Affected Surfaces

- `crates/fs-sync/src/bidirectional.rs` & `crates/fs-sync/src/scheduler.rs`: `BidirectionalSyncEngine`, divergence classifier (`InSync`, `FastForwardLocal`, `FastForwardRemote`, `Diverged`), `ConflictPolicy` executors, and `AutoSyncScheduler`.
- `crates/fs-sync/src/lib.rs` & `crates/fs-sync/src/merge.rs`: Wire Stage 5 `MergeDriver` chain (`ThreeWayTextMergeDriver`, etc.) and `SyncTransport` / `SyncAnchor` updates into bidirectional commit publication.

## Approach

- Classify peer lineage via `LogicalLineageId` and DAG LCA; fast-forward without creating unnecessary merge commits when one peer strictly leads.
- On divergence, run 3-way merge using Stage 5 `MergeDriver`s: auto-publish a multi-parent merge commit when conflict-free, and under default `FailAndStage` persist a `StagedMergeSession` on any conflict while leaving both peer `HEAD`s intact (`INV-015`, `INV-016`).
- Guard publication with expected `HEAD`, `BranchEpoch`, and optional `BranchLease`/`FencingToken` before advancing `SyncAnchor`s on both devices.
- Bound `AutoSyncScheduler` (`SYN-011`) with debounce, exponential retry backoff, rate/concurrency caps, and `ChangeFeedHub` `ResyncRequired` handling (`INV-027`).

## Dependencies and Coordination

- **Blocked by:** `T0001`.
- **Blocks:** `T0007`.
- **Coordination risks:** Runs in parallel with `T0002` in Wave 1 and modifies only `crates/fs-sync`.

## Acceptance

- [x] Disjoint divergent edits across two peers auto-merge into a multi-parent commit and advance both `SyncAnchor`s.
- [x] Overlapping edits under default `ConflictPolicy::FailAndStage` stage a `StagedMergeSession` without altering either peer's `HEAD` (`INV-015`, `INV-016`); `OursWins`, `TheirsWins`, and `DuplicateConflictCopy` produce deterministic outcomes.
- [x] `AutoSyncScheduler` converges peers on `Interval` and `ChangeFeedHub` triggers while honoring concurrency/rate caps and backing off cleanly on disconnected peers.

## Out of Scope

- Automated semantic AI-agent conflict resolution inside `FailAndStage` or cluster Raft implementation (`T0003`).