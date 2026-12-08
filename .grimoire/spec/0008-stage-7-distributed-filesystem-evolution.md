# Stage 7: Distributed Filesystem Evolution (Stage C -> Stage D)

**Spec ID:** 0008
**Status:** Implemented
**Date:** 2026-12-08
**Sources:**
- [CONSTITUTION.md](../../CONSTITUTION.md) (Article 1, Article 2, Article 3, Article 5)
- [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md) (`fs-core` purity and static integration)
- [ADR-0008](../adr/0008-freeze-tiered-metadata-engine.md) (`Route D` deterministic `WalOp` + checkpoint primary)
- [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md) (Remote bounds & `Unknown` idempotency)
- [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md) (Sync/merge & `ChangeFeedHub` seams)
- [ADR-0017](../adr/0017-stage-6-remote-storage-and-advanced-optimization.md) (Stage B remote `OpenDalBlobStore` & tiering)
- [ADR-0018](../adr/0018-stage-7-distributed-filesystem-evolution.md) (Stage 7 architecture decisions)
- [CONTEXT.md](../CONTEXT.md)
- Settled Stage 7 refine handoff (User choices A1–A5, 2026-12-08)

## Requirements

### Req 1: Pure `fs-core` Stage 7 Distributed Contracts & `BackendCapabilities` Honesty (`INV-025`)
1. `crates/fs-core` MUST declare pure, dependency-free Stage 7 domain types, errors, and capability flags without adding network, RPC, async runtime, or database dependencies to `crates/fs-core/Cargo.toml` (`ADR-0001`, `CONSTITUTION.md` Art. 1 §2).
2. `BackendCapabilities` MUST expose backward-compatible (`#[serde(default)]`) flags for `supports_remote_metadata`, `supports_leases_and_fencing`, `supports_consensus_ha`, `supports_sharding`, and `supports_quorum_data`.
3. `FsError` MUST distinguish `StaleLease` (`EFENCED`/`ESTALE`), `NotLeader` (with optional leader hint), `WrongShard` (with `ShardEpoch` hint), `CrossShardNotSupported` (`EXDEV`), and `QuorumUnavailable` (`EIO`/`EAGAIN`) so callers and protocols never conflate fencing, routing, or capability failures.
4. All single-node backends MUST honestly report `false` for unsupported distributed capabilities and fail closed (`FsError::CapabilityUnsupported`) when distributed guarantees are requested (`INV-025`).

### Req 2: Stage 7A `RemoteMetadataBackend`, Per-Branch Lease & `FencingToken`, and Durable `Unknown` Query Protocol (`INV-024`, `INV-029`)
1. A new workspace crate `crates/fs-cluster` MUST provide `RemoteMetadataBackend` implementing `fs_core::MetadataStore` over a pluggable `ClusterTransport` supporting both:
   - a deterministic, fault-injectable in-process network transport (`InMemoryFaultTransport`); and
   - a real loopback TCP/HTTP transport reusing `axum`/`tokio` (`HttpClusterTransport` with JSON control payloads and length-prefixed binary bulk/WAL frames, zero `protoc`/`tonic` toolchain dependency).
2. `LeaseManager` MUST grant per-`Branch` write leases (`LeaseId`, monotonically increasing `FencingToken: u64` tied to consensus term/index, bounded TTL, explicit renewal, and revocation) alongside shard leader leases.
3. Every mutating metadata RPC (`apply_plan`, branch/snapshot/commit/object mutations, `publish_commit`, `rollback_branch`) MUST carry and validate `(LeaseId, FencingToken)` server-side; expired, revoked, or superseded tokens MUST be rejected with `FsError::StaleLease`, invalidate client dirty buffers, and prevent stale handles (`INV-029`).
4. `RemoteMetadataBackend` MUST enforce bounded `MutationPlan` limits (`max_ops`, `max_bytes`, `max_duration`) before committing (`ADR-0010`).
5. The bounded `OperationId -> (payload_digest, CommitOutcome)` idempotency table MUST be persisted inside `Route D`'s replicated `WalOp` log and periodic checkpoints so `MetadataStore::lookup_operation` resolves `CommitOutcome::Unknown` deterministically across process restarts and leader failover while rejecting mismatched `payload_digest` submissions (`INV-024`).

### Req 3: Stage 7B Sans-I/O Raft HA Consensus over `Route D` `WalOp` & Checkpoint `InstallSnapshot`
1. `crates/fs-cluster` MUST implement a self-contained deterministic Sans-I/O Raft consensus core (`RaftMetadataGroup`) supporting `PreVote`, leader election, `AppendEntries`, checkpoint-backed `InstallSnapshot`, `ReadIndex` / leader-lease linearizable reads (`ReadConsistency::Linearizable` vs `LeaseRead` vs `BoundedStale`), and single-step membership add/remove.
2. `RaftMetadataGroup` MUST replicate `Route D`'s deterministic `WalOp` transitions (including `OperationId` idempotency entries and `BranchLease` state transitions) directly into a durable Raft log and hard-state store (`term`, `voted_for`, `commit_index`) on each replica (`ADR-0008`).
3. Lagging or newly added followers whose required log prefix has been compacted MUST catch up atomically via `Route D` checkpoint snapshot transfer (`InstallSnapshot`) without corrupting `ActiveState` or `DurableState` (`INV-004`).

### Req 4: Stage 7B Volume-Granular Sharding (`1..N` Shards/Pool), Versioned `ShardMap`, and Cross-Volume Boundary (`INV-025`)
1. A `StoragePool` MUST support partitioning into `1..N` metadata shards (`ShardId`) at `Volume` granularity via a replicated versioned `ShardMap` carrying a monotonic `ShardEpoch` (`N = 1` degenerates cleanly to Pool-level sharding).
2. `ShardedMetadataRouter` MUST route `Volume` and `Branch` operations to the owning shard leader and automatically refresh its cached `ShardMap` upon `NotLeader` or `WrongShard` redirects.
3. Cross-`Volume` (cross-shard) atomic metadata operations MUST fail closed with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`) rather than splitting atomicity or introducing an ad-hoc 2PC coordinator.

### Req 5: Stage 7B Dual-Topology `DistributedDataPlane` (`ST-014`) & Fenced GC (`INV-003`, `INV-009`, `INV-022`, `INV-023`)
1. `crates/fs-cluster` MUST expose two distributed `BlobStore` topologies behind `fs_core::BlobStore`:
   - `SharedObjectDataPlane`: wraps Stage 6 `OpenDalBlobStore` with a bounded per-node read cache and `FencingToken`-scoped staging paths (`Data-First, Metadata-Second`, `INV-003`).
   - `QuorumChunkDataPlane`: stores chunks across multiple storage nodes with configurable $W$-of-$N$ write quorum (`W > N/2`), BLAKE3 digest verification on write and read, shard-aware replica placement, automatic read failover across healthy replicas, and optional inline/background read-repair.
2. Distributed GC (`FencedGc`) MUST enforce `Data-First, Metadata-Second` and the 5-state `Blob` lifecycle (`Staged -> Published -> Retired -> Reclaimable -> Deleted`), requiring a valid shard lease + `FencingToken` and zero active `ReaderPin`s before physical deletion or segment/chunk reclamation (`INV-009`, `INV-022`, `INV-023`).
3. Staged orphan blobs from fenced writers or interrupted uploads MUST be cleaned safely without affecting `Published` or pinned objects.

### Req 6: Stage 7B Multi-Client Concurrent Linearizability & Cache/Handle Invalidation (`INV-013`, `INV-021`, `INV-029`)
1. Multiple concurrent clients connected to the cluster MUST observe linearizable metadata visibility across `Linearizable` / `ReadIndex` reads and committed writes (`INV-013`).
2. `Branch` `Rollback` replicated through Raft MUST increment `BranchEpoch`, revoke prior active write leases if configured or fence stale-epoch handles, invalidate distributed client metadata/dirty-buffer caches, and return `ESTALE` / `StaleEpoch` on subsequent stale handle IO while enforcing `DualTrackQuota` and `CapabilitySet` checks (`INV-021`, `INV-029`).

### Req 7: Stage 7B Bidirectional Sync (`SYN-009`), Cross-Device Conflict Merge (`SYN-010`, `VER-012`), & Bounded Auto-Sync (`SYN-011`)
1. `crates/fs-sync` MUST implement `BidirectionalSyncEngine` (`SYN-009`) comparing peer `Branch` heads via `LogicalLineageId`, `Commit` DAG lowest common ancestor (LCA), and `SyncAnchor`s to classify states as `InSync`, `FastForwardLocal`, `FastForwardRemote`, or `Diverged`.
2. On divergence, `BidirectionalSyncEngine` MUST execute 3-way merge using Stage 5's pluggable `MergeDriver` chain (`ThreeWayTextMergeDriver`, etc.) and apply the configured `ConflictPolicy`:
   - `FailAndStage` (default on conflict): when zero conflicts exist, auto-publish a multi-parent merge commit; when any conflict exists, persist a `StagedMergeSession` and leave both peer heads untouched (`INV-015`, `INV-016`).
   - Explicit overrides: `AutoMergeOrStage`, `OursWins`, `TheirsWins`, and `DuplicateConflictCopy` (`path.conflict-<device>-<commit_short>`).
3. Publishing resolved bidirectional updates MUST check expected target `HEAD`, `BranchEpoch`, and (when distributed) `BranchLease` / `FencingToken`, updating `SyncAnchor`s atomically on both devices.
4. `AutoSyncScheduler` (`SYN-011`) MUST support `Interval` and `ChangeFeedHub`-triggered sync cycles with bounded debounce, exponential backoff on failure, bandwidth/concurrency caps, and distributed lease coordination.

### Req 8: Daemon Cluster Mode (`fs-server`), Builder & CLI (`fs-cli`) Integration with Zero Standalone Regression
1. `fs-storage::builder` / `fs-server` MUST wire Stage 7 cluster configuration (`ClusterNodeConfig`, Raft peers, shard count, distributed data plane mode) while preserving zero Raft/network overhead for Standalone and Embedded pools.
2. `fs-server` MUST expose cluster HTTP and MCP endpoints for peer Raft/transport RPC, lease acquisition/renewal/revocation, shard map inspection, quorum node status, bidirectional sync, and auto-sync control.
3. `fs-cli` MUST expose Stage 7 management subcommands (`cluster`, `lease`, `shard`, `sync bidirectional`, `auto-sync`).

### Req 9: Stage 7 Exit Gate Verification & Report
1. An automated exit-gate suite (`tests/stage7_exit_gate`) MUST verify network partitions (symmetric, asymmetric, split-brain), lease expiry & stale fencing, dropped-ack `Unknown` failover recovery, Raft leader failover & `InstallSnapshot`, `Volume` sharding & `EXDEV`, dual-topology `DistributedDataPlane` & Fenced GC, multi-client linearizability & `ESTALE`, bidirectional conflict convergence, and Stage 0–6 non-regression.
2. Verification outcomes and fault/partition/failover metrics MUST be documented in `docs/STAGE-7-REPORT.md`.

## Solution

Stage 7 splits cleanly into two sequential-then-convergent tracks built on top of frozen `Route D` (`WalOp` + checkpoint), `MutationPlan`, `OpenDalBlobStore`, and `fs-sync`:

1. **Stage 7A (`fs-core` contracts + `fs-cluster` remote metadata/lease/fencing + `Route D` durable `OperationId`):** Extend `fs-core` with lease, fencing, shard, and sync-policy types; persist `OperationId` outcomes and `LeaseRecord`s in `Route D`'s `WalOp` log and checkpoint; implement `ClusterTransport` (deterministic in-memory fault transport + `axum`/HTTP+framed loopback TCP), `LeaseManager`, and `RemoteMetadataBackend`.
2. **Stage 7B (Sans-I/O Raft HA + `ShardMap` + `DistributedDataPlane` + `BidirectionalSyncEngine`):** Wrap `Route D`'s deterministic `WalOp` applier inside a Sans-I/O Raft state machine (`PreVote`, `AppendEntries`, checkpoint `InstallSnapshot`, `ReadIndex`); add `Volume`-granular `ShardMap` routing (`1..N` shards/Pool); build `SharedObjectDataPlane`, `QuorumChunkDataPlane`, and `FencedGc`; extend `fs-sync` with LCA bidirectional merge (`ConflictPolicy`) and `AutoSyncScheduler`; wire into `fs-server`, `fs-cli`, and `tests/stage7_exit_gate`.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| Distributed Core Contracts | `fs-core` → `fs-cluster`, `fs-storage`, `fs-sync`, `fs-server` | Pure Rust types (`LeaseId`, `FencingToken`, `ShardId`, `ShardEpoch`, `ConflictPolicy`, `BackendCapabilities`, `FsError` extensions) with `#[serde(default)]` compatibility | Zero-dependency contract shared across standalone and cluster modes (`INV-025`) |
| `ClusterTransport` | `RemoteMetadataBackend` / `RaftMetadataGroup` / `QuorumChunkDataPlane` ↔ Peer Nodes | Serialized RPC envelopes (`JSON` control + length-prefixed binary bulk/WAL frames) and target `NodeId` | Deterministic fault-injectable in-process delivery or real loopback TCP/HTTP delivery |
| Replicated `Route D` State Machine | `RaftMetadataGroup` → `Route D` (`fs-storage`) | Committed Raft log entries (`WalOp` + `OperationId` + `BranchLease` + `ShardMap` ops) or checkpoint snapshot bytes | Deterministic state application, durable `lookup_operation`, atomic snapshot catch-up (`INV-004`, `INV-024`) |
| `LeaseManager` & Fencing Guard | `RemoteMetadataBackend` / `DistributedDataPlane` / `FencedGc` → `LeaseManager` | `(BranchId, LeaseId, FencingToken)` on every mutation/GC commit | Monotonic term-bound validation; `FsError::StaleLease` + dirty cache drop on stale/expired token (`INV-029`) |
| `ShardedMetadataRouter` | Client `MetadataStore` → `ShardMap` & `RaftMetadataGroup`s | `VolumeId` / `BranchId` scoped `MutationPlan` or read query + `ReadConsistency` | Leader/shard routing, automatic redirect refresh on `NotLeader`/`WrongShard`, `EXDEV` on cross-Volume atomic writes (`INV-025`) |
| `DistributedDataPlane` & `FencedGc` | `fs-core::BlobStore` / `GcEngine` → `SharedObjectDataPlane` / `QuorumChunkDataPlane` | `BlobId`, payload bytes, `FencingToken`, `LocationGeneration`, active `ReaderPin`s | Data-First staged writes, $W$-of-$N$ BLAKE3 quorum durability, failover/read-repair, and pin/lease-safe GC (`INV-003`, `INV-009`, `INV-022`, `INV-023`) |
| `BidirectionalSyncEngine` & `AutoSyncScheduler` | `fs-sync` ↔ Local/Remote `SyncTransport` + `ChangeFeedHub` + `MergeDriver` | Peer `BranchId`, `LogicalLineageId`, `SyncAnchor`, `ConflictPolicy`, `AutoSyncPolicy`, optional `BranchLease` | LCA divergence classification, clean auto-merge or `FailAndStage` `StagedMergeSession` (`INV-015`, `INV-016`), bounded automatic convergence (`SYN-009`–`SYN-011`) |
| Cluster Daemon & CLI | `fs-server` / `fs-cli` → `fs-cluster` + `fs-sync` | `ClusterNodeConfig`, admin/capability auth tokens, CLI flags | HTTP/MCP cluster/sync/lease endpoints and CLI commands without regressing standalone pools |

## End-to-End Tests

### 1. Stage 7A Remote Metadata Lease, Stale Fencing Rejection, and Bounded `MutationPlan`
- **Given:** A remote `MetadataStore` server with `LeaseManager` (`ttl = 500ms`), client A holding `FencingToken = 1` on `Branch B`, and client B acquiring a newer lease `FencingToken = 2` after expiry/revocation.
- **When:** Client A attempts `apply_plan` with stale `FencingToken = 1`, and client B submits an oversized `MutationPlan` exceeding `max_ops`/`max_bytes` followed by a valid bounded plan.
- **Then:** Client A is rejected with `FsError::StaleLease`, its dirty buffers are discarded, the oversized plan is rejected without partial state change (`INV-004`), and client B's valid bounded plan commits cleanly.

### 2. Dropped-Ack `Unknown` Outcome Idempotent Resolution Across Leader Failover (`INV-024`)
- **Given:** A 3-node `RaftMetadataGroup` where client A submits a non-idempotent `MutationPlan` (`op_id = X`, `payload_digest = D`) that commits on the leader, followed by a dropped response ack (`CommitOutcome::Unknown`) and an immediate leader failover.
- **When:** Client A executes `lookup_operation(X, D)` against the newly elected leader, and an adversarial caller invokes `lookup_operation(X, wrong_digest)`.
- **Then:** The new leader returns the exact persisted `CommitOutcome::Committed` from the replicated `Route D` WAL/checkpoint without re-applying the mutation, while the mismatched digest query fails closed (`INV-024`).

### 3. Symmetric & Asymmetric Network Partition + Split-Brain Prevention
- **Given:** A 5-node `RaftMetadataGroup` (`N1` leader on majority `{N1, N2, N3}` or isolated on minority `{N1, N2}`) running under `InMemoryFaultTransport` partition rules.
- **When:** `N1` is partitioned into a minority `{N1, N2}` while `{N3, N4, N5}` elects a new leader `N3` at a higher term, and a client still connected to old leader `N1` issues a linearizable read and a leased write, plus an asymmetric partition where `N1` reaches `N3` only via `N2`.
- **Then:** Majority `{N3, N4, N5}` advances commits normally; isolated `N1` fails `ReadIndex` / lease checks and cannot commit; old-term writes/leases are fenced upon partition heal without dual leaders or committed data loss.

### 4. Raft Leader Failover & Checkpoint `InstallSnapshot` Catch-Up
- **Given:** A 3-node `RaftMetadataGroup` where node `N3` is disconnected while the leader processes thousands of `WalOp`s and compacts its Raft log into a `Route D` checkpoint.
- **When:** The active leader crashes (simulating hard stop), `N2` wins election via `PreVote` + election, and `N3` reconnects with a compacted log gap.
- **Then:** `N2` serves linearizable reads and writes continuously, `N3` catches up via `Route D` checkpoint `InstallSnapshot` rather than truncated log entries, and all 3 nodes converge to identical state hashes.

### 5. Volume-Granular Sharding, `ShardEpoch` Redirect Refresh, and Cross-Volume `EXDEV` Rejection (`INV-025`)
- **Given:** A `StoragePool` configured with `2` shards (`Shard 0` owning `Volume A`, `Shard 1` owning `Volume B`) on a multi-node cluster.
- **When:** A client with a stale `ShardMap` sends a `Volume B` write to `Shard 0` or a non-leader replica, and subsequently attempts a cross-Volume atomic `MutationPlan` spanning `Volume A` and `Volume B`.
- **Then:** The single-Volume write transparently refreshes `ShardMap` (`ShardEpoch`) via `WrongShard`/`NotLeader` redirect and succeeds, while the cross-Volume atomic operation fails closed with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`).

### 6. Dual-Topology Distributed Data Plane: `SharedObjectDataPlane` & `QuorumChunkDataPlane` (`INV-003`)
- **Given:** A cluster running `SharedObjectDataPlane` (over `OpenDalBlobStore` / `MockS3Server`) and a 3-node `QuorumChunkDataPlane` configured with `W = 2, N = 3`.
- **When:** A writer with a valid `FencingToken` stages and commits blobs under `SharedObjectDataPlane`, a fenced writer leaves an aborted staged object, and 1 of 3 chunk replicas in `QuorumChunkDataPlane` goes offline or suffers a 1-byte silent corruption during reads/writes.
- **Then:** `Data-First, Metadata-Second` holds (`INV-003`), valid `2/3` quorum writes succeed, reads fail over or detect corruption via BLAKE3 and read-repair from healthy replicas, and dropping below quorum (`< 2` nodes) fails writes closed with `FsError::QuorumUnavailable`.

### 7. Distributed Fenced GC Under Concurrent `ReaderPin` and Stale Lease (`INV-009`, `INV-022`, `INV-023`)
- **Given:** A cluster with `Published` and `Retired` blobs where a reader holds an active `ReaderPin` on a segment/chunk and an expired GC worker holds a stale `FencingToken`.
- **When:** The stale GC worker attempts physical reclamation, and later an authorized GC worker runs `Retired -> Reclaimable -> Deleted` while the `ReaderPin` is held and then released.
- **Then:** The stale GC worker is fenced (`StaleLease`); the authorized GC worker preserves the pinned chunk until `ReaderPin` release (`INV-009`, `INV-022`, `INV-023`), preventing premature deletion and resurrection.

### 8. Multi-Client Concurrent Linearizable Writes, Rollback `BranchEpoch`, and `ESTALE` (`INV-013`, `INV-021`, `INV-029`)
- **Given:** Two clients (`Client A` and `Client B`) accessing the same `Branch` through cluster-backed `fs-server` instances with active open file handles and cached metadata.
- **When:** `Client A` acquires the `BranchLease`, writes and commits file updates, `Client B` performs a `Linearizable` read, and an admin issues `rollback_branch` through Raft.
- **Then:** `Client B` observes `Client A`'s committed data immediately (`INV-013`); after `rollback_branch`, `BranchEpoch` increments across the cluster, caches invalidate, and open handles from pre-rollback epoch return `ESTALE` (`INV-021`, `INV-029`).

### 9. Bidirectional Multi-Device Sync: Auto-Merge, `FailAndStage`, & `AutoSyncScheduler` (`SYN-009`–`SYN-011`, `VER-012`)
- **Given:** Two peer devices sharing a `LogicalLineageId` that diverge from a common `Commit` LCA: first modifying disjoint files, then modifying overlapping lines of the same file.
- **When:** `BidirectionalSyncEngine` runs with default `ConflictPolicy::FailAndStage` and subsequently under `AutoSyncScheduler` (`ChangeFeedHub` trigger) after explicit resolution via `OursWins` / `DuplicateConflictCopy`.
- **Then:** Disjoint divergent edits auto-merge into a multi-parent `Commit` and advance both `SyncAnchor`s; overlapping conflicting edits fail closed into a `StagedMergeSession` leaving both peer heads intact (`INV-015`, `INV-016`); post-resolution `AutoSyncScheduler` converges both peers cleanly within rate/concurrency bounds.

### 10. Cluster Daemon + CLI E2E and Standalone Stage 0–6 Non-Regression
- **Given:** Multi-node `fs-server` instances started in cluster mode via `loopback` HTTP transport alongside a Standalone local `Pack` + `Route D` pool.
- **When:** `fs-cli` exercises `cluster`, `lease`, `shard`, `sync bidirectional`, and `auto-sync` commands, and the full Stage 0–6 test suite runs.
- **Then:** Cluster CLI operations succeed end-to-end, standalone pools incur zero Raft/network overhead, and all Stage 0–6 tests remain green.

## Decisions

- **Choice:** New crate `crates/fs-cluster` + `axum`/`tokio` HTTP & length-prefixed binary `ClusterTransport` (plus `InMemoryFaultTransport`), avoiding `tonic`/`protoc`.
  - **Reason/source:** Preserves `fs-core` dependency purity ([ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0018](../adr/0018-stage-7-distributed-filesystem-evolution.md)) and reuses workspace `axum`/`tokio` dependencies without introducing external protobuf build dependencies.
- **Choice:** Self-contained deterministic Sans-I/O Raft core directly replicating `Route D` `WalOp` + checkpoint snapshots (`ADR-0008`, `ADR-0018`).
  - **Reason/source:** `Route D` already uses deterministic `WalOp` transitions and checkpoints; Sans-I/O Raft enables deterministic partition/failover tests without external Raft framework impedance mismatch.
- **Choice:** `Volume`-granular sharding (`1..N` shards/Pool, `ShardMap` + `ShardEpoch`) with fail-closed `EXDEV` for cross-Volume atomic transactions (`ADR-0018`, `INV-025`).
  - **Reason/source:** Aligns with `Volume` as the filesystem semantic boundary while avoiding distributed 2PC complexity in Stage 7.
- **Choice:** Per-`Branch` `BranchLease` + monotonic `FencingToken` + Raft-persisted bounded `OperationId` table (`ADR-0010`, `ADR-0018`, `INV-024`, `INV-029`).
  - **Reason/source:** Prevents split-brain writes on metadata and data planes and guarantees `Unknown` outcomes survive leader failover.
- **Choice:** Dual-topology `DistributedDataPlane` (`SharedObjectDataPlane` + `QuorumChunkDataPlane` $W$-of-$N$) + Fenced GC (`ADR-0017`, `ADR-0018`).
  - **Reason/source:** Covers both cloud/shared S3 deployments and multi-node self-hosted quorum storage without violating `INV-003`, `INV-009`, `INV-022`, `INV-023`.
- **Choice:** `BidirectionalSyncEngine` with clean 3-way auto-merge + `FailAndStage` default on conflict (`INV-015`, `INV-016`) + `AutoSyncScheduler` (`SYN-009`–`SYN-011`, `VER-012`, `ADR-0018`).
  - **Reason/source:** Automates safe divergent merges while never silently discarding conflicting user/agent edits.

## Test Plan

- **Unit & Property Tests:** Sans-I/O Raft state machine transition invariants (`ElectionSafety`, `LogMatching`, `LeaderCompleteness`), `FencingToken` monotonicity, `ShardMap` epoch routing, `MutationPlan` bounds, `OperationId` digest conflict checks, `QuorumChunkDataPlane` $W$-of-$N$ math & BLAKE3 tamper detection, and `BidirectionalSyncEngine` LCA/conflict policy matrix.
- **Deterministic Fault & Partition Simulation:** Seeded `InMemoryFaultTransport` matrix testing symmetric partitions, asymmetric partitions, packet drops (`Unknown` acks), message reordering, lease expiration under GC pauses, and sequential leader/storage crashes.
- **Real Loopback Multi-Node Integration & Exit Gate:** Multi-process/multi-task `HttpClusterTransport` cluster tests in `tests/stage7_exit_gate` + full workspace regression (`cargo test --workspace` + Stage 0–6 exit gates), summarized in `docs/STAGE-7-REPORT.md`.

## Out of Scope

- Dynamic automatic shard splitting, cross-shard live rebalancing, or distributed cross-`Volume` 2PC atomic transactions (cross-Volume returns `EXDEV`).
- Joint-consensus multi-node Raft membership changes (single-step add/remove only).
- RDMA / kernel-bypass networking (`ibverbs`) or cross-datacenter geo-replicated multi-region Paxos/CRAQ.
- Automatic semantic AI-agent conflict resolution inside `FailAndStage` (conflict sessions are staged for explicit driver/user/agent resolution).

## Future Evolution

- Dynamic shard splitting/migration across Raft groups (`ShardMap` online range handoff) and optional cross-shard 2PC if multi-Volume atomic workloads emerge.
- Joint consensus (`C_old,new`) configuration changes and learner/non-voting read replicas for geo-distributed read scaling.