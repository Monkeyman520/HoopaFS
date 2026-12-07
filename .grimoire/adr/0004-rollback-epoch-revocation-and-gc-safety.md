# Rollback Epoch Forced Revocation, Hybrid GC State Machine, and Physical Reserves

**Status:** Accepted
**Date:** 2026-12-07

## Context

Two core lifecycles create subtle corruption hazards:
1. Allowing active file handles opened before a `Branch` `Rollback` to keep reading/writing stale buffers or mutated extents creates split-brain state against `INV-008` (open-unlinked handles).
2. Reclaiming immutable blobs purely on transient `refcount == 0` or overwriting compacted segment slots while concurrent readers or stale handles still access old physical offsets causes use-after-free data corruption (`INV-009`, `INV-022`, `INV-023`). Additionally, hitting `ENOSPC` without reserved maintenance space deadlocks deletion and GC (`INV-028`). (v0.3 ADR-022, ADR-050, ADR-051, ADR-061, ADR-067; CONSTITUTION Articles 2 & 3).

## Decision

1. **Rollback `BranchEpoch` Forced Revocation:** Every `Branch` maintains a monotonically increasing `BranchEpoch`. `Rollback` atomically switches `HEAD`, increments `Epoch`, discards dirty buffers for that branch, and issues active cache invalidations (including FUSE invalidation). Any subsequent read, write, or flush on a handle carrying a prior `Epoch` MUST return `ESTALE` (`INV-029`). `INV-008` (open-unlinked handle access) is explicitly scoped to within the same `Epoch`.
2. **Five-State Blob Lifecycle & Reader Pin:** Every `Blob` transitions through `Staged -> Published -> Retired -> Reclaimable -> Deleted`. `Retired -> Reclaimable` MUST be mutually exclusive with acquiring any new reference, and `Reclaimable` objects MUST NEVER be resurrected (`INV-009`, `INV-022`). Compaction writes and verifies new copies first, atomically flips `LocationGeneration`, and MUST NOT reuse or delete old segment space until all prior `ReaderPin` guards exit (`INV-023`).
3. **Pool Physical Reserves:** Every persistent `StoragePool` enforces `Metadata Reserve`, `Maintenance Reserve`, and `Emergency Reserve` unreachable by normal user writes so deletion, GC, compaction, and recovery continue making progress near `ENOSPC` (`INV-028`).

## Consequences

- Eliminates semantic tension between `Rollback` and open-unlinked handles with deterministic `ESTALE` behavior.
- Guarantees safe lock-minimal concurrent reads alongside background GC and Pack compaction.
- Requires Stage 0 Prototype F to prove all transitions, `ESTALE` revocation, and `ENOSPC` progress under injected faults.
