# Volume Sharding, ShardMap Router, and Multi-Client Coherence

**Ticket ID:** T0004
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 4 & Req 6), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Implement `Volume`-granular sharding (`1..N` shards per `StoragePool`, degrading to Pool sharding at `N = 1`) via a replicated versioned `ShardMap` (`ShardEpoch`), `ShardedMetadataRouter` with automatic `NotLeader` / `WrongShard` redirect refresh, fail-closed `CrossShardNotSupported` (`EXDEV`) rejection on cross-Volume atomic mutations (`INV-025`), and multi-client linearizable coherence with cluster-wide `BranchEpoch` rollback invalidation (`INV-013`, `INV-021`, `INV-029`).

## Affected Surfaces

- `crates/fs-cluster/src/shard/`: `ShardMap`, `ShardEpoch`, `ShardedMetadataRouter`, and cross-Volume transaction guard.
- `crates/fs-cluster/src/coherence.rs`: Client metadata/dirty-buffer coherence tracker, lease-loss cache purge, and Raft-replicated `BranchEpoch` rollback invalidation returning `ESTALE` (`INV-013`, `INV-029`).

## Approach

- Replicate `ShardMap` updates through shard `0` (control/root `RaftMetadataGroup`) with monotonic `ShardEpoch` so stale client route caches receive `WrongShard` / `NotLeader` hints and automatically refresh.
- Reject any `MutationPlan` or batch operation attempting to mutate across distinct `VolumeId`s / `ShardId`s upfront with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`).
- Propagate `Branch` `Rollback` (`BranchEpoch` bump) and lease revocation events to connected client caches so pre-rollback handles return `ESTALE` on subsequent IO while preserving `DualTrackQuota` and `CapabilitySet` enforcement (`INV-021`, `INV-029`).

## Dependencies and Coordination

- **Blocked by:** `T0003`.
- **Blocks:** `T0007`.
- **Coordination risks:** Runs in parallel with `T0005` in Wave 3; `T0004` owns `crates/fs-cluster/src/shard/` and `coherence.rs` (`MetadataStore` surface) while `T0005` owns `dataplane/` and `gc.rs`.

## Acceptance

- [x] Multi-shard pool (`N >= 2` shards) routes `Volume`-scoped operations to distinct `RaftMetadataGroup`s while `N = 1` cleanly runs as Pool-level sharding.
- [x] Stale-`ShardEpoch` / non-leader requests automatically refresh `ShardMap` and succeed; cross-Volume atomic transactions fail closed with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`).
- [x] Concurrent clients observe linearizable reads (`ReadIndex`), and replicated `rollback_branch` invalidates client caches so stale-epoch open handles return `ESTALE` (`INV-013`, `INV-021`, `INV-029`).

## Out of Scope

- Dynamic automatic shard splitting/migration and cross-shard distributed 2PC transactions.