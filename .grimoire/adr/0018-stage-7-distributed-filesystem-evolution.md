# Stage 7 Distributed Filesystem Evolution (Stage C -> Stage D)

**Status:** Completed
**Date:** 2026-12-08

## Context

Stages 0–6 established the embedded core kernel (`fs-core`), tiered metadata architecture ([ADR-0008](./0008-freeze-tiered-metadata-engine.md): `Route D` `Arc` in-memory persistent B-Tree + sequential `CRC32C` `WalOp` log + checkpoint primary, `Route C` `redb` cold fallback), remote transaction bounds and `OperationId` `Unknown` semantics ([ADR-0010](./0010-freeze-portable-image-recovery-and-remote-contracts.md)), unidirectional sync and staged 3-way merge ([ADR-0016](./0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)), and Stage B remote S3/OpenDAL blob tiering ([ADR-0017](./0017-stage-6-remote-storage-and-advanced-optimization.md)).

Per `CONSTITUTION.md` Article 5, single-node stages deferred distributed consensus, lease services, sharding, and multi-node cache coherence to Phase 6 (`ST-014`, `SYN-009`–`SYN-011`, `VER-012`). Delivering Stage C (`Remote Metadata + Lease + Fencing + Unknown Query`) and Stage D (`Volume/Pool Sharding + Raft HA + Distributed Data Plane + Bidirectional Sync & Multi-Device Conflict Merge`) requires locking the following architectural boundaries:

- **Workspace & RPC Transport:** Introducing `crates/fs-cluster` vs embedding inside `fs-storage`/`fs-server`, and choosing between `tonic`/gRPC (requiring `protoc` build tooling) vs reusing `axum`/`tokio` HTTP/1.1 + JSON and length-prefixed binary frames behind a pluggable `ClusterTransport` trait.
- **HA Consensus Engine:** Adopting an external Raft framework (e.g., `openraft`) vs building a self-contained deterministic Sans-I/O Raft core directly driving `Route D`'s deterministic `WalOp` state machine and checkpoint snapshots.
- **Sharding Granularity:** Coarse `StoragePool`-only Raft groups vs `Volume`-granular sharding (`1..N` shards per `StoragePool`, degrading to Pool sharding at `N = 1`) with an explicit boundary on cross-Volume atomic transactions.
- **Lease, Fencing & `Unknown` Durability:** Pool-wide locks vs per-`Branch` write leases with monotonic `FencingToken`s and Raft-replicated `OperationId` idempotency tables.
- **Distributed Data Plane Topology:** Relying solely on external S3/OpenDAL vs supporting both shared object storage (`SharedObjectDataPlane`) and multi-node quorum chunk replication (`QuorumChunkDataPlane`) with Fenced GC.
- **Bidirectional Sync Policy:** Manual-only conflict resolution vs clean 3-way auto-merge with `FailAndStage` default on conflicts (`INV-015`, `INV-016`) and bounded `AutoSyncScheduler` (`SYN-011`).

## Decision

1. **Dedicated `crates/fs-cluster` & Dual-Track `ClusterTransport`:**
   - Introduce workspace crate `crates/fs-cluster` owning remote metadata client/server, `BranchLease` & `FencingToken` coordination, `RaftMetadataGroup`, `ShardMap`, `DistributedDataPlane`, and Fenced GC, preserving `fs-core` zero-network dependency purity ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)).
   - Reuse workspace `axum` and `tokio` over HTTP/1.1 + JSON control payloads and length-prefixed binary bulk/WAL frames (zero `protoc`/`tonic` toolchain dependency) behind a `ClusterTransport` trait paired with an in-process deterministic fault-injectable network transport and a real loopback TCP/HTTP transport.

2. **Per-`Branch` Lease, Monotonic `FencingToken`, & Replicated `OperationId` `Unknown` Protocol (Stage 7A):**
   - Grant per-`Branch` write leases (`LeaseId`, monotonic `FencingToken: u64` anchored to consensus term/index, bounded TTL, explicit renewal, and revocation) alongside shard leader leases.
   - Require every mutating metadata RPC and distributed blob commit/GC operation to present a valid `(LeaseId, FencingToken)` verified server-side; stale or expired tokens fail closed with `FsError::StaleLease` (`EFENCED`/`ESTALE`) and invalidate client dirty buffers (`INV-029`).
   - Enforce bounded `MutationPlan` limits (`max_ops`, `max_bytes`, `max_duration`) and persist the bounded `OperationId -> (payload_digest, CommitOutcome)` idempotency table inside `Route D`'s Raft-replicated `WalOp` log and periodic checkpoints so `lookup_operation` resolves `Unknown` outcomes consistently across node restarts and leader failover while rejecting mismatched payload digests (`INV-024`).

3. **Self-Contained Sans-I/O Raft HA Over `Route D` `WalOp` (Stage 7B):**
   - Implement a deterministic Sans-I/O Raft core (`PreVote`, leader election, `AppendEntries`, `Route D` checkpoint-backed `InstallSnapshot`, `ReadIndex`/leader-lease linearizable reads, single-step membership add/remove, durable Raft hard-state/log persistence) directly driving `Route D`'s deterministic `WalOp` state machine ([ADR-0008](./0008-freeze-tiered-metadata-engine.md)).
   - Reject external Raft framework coupling (`openraft`) to avoid runtime/storage impedance mismatches and keep network partition and failover simulation 100% deterministic.

4. **`Volume`-Granular `ShardMap` Sharding & Fail-Closed `EXDEV` Cross-Volume Boundary (Stage 7B):**
   - Partition each `StoragePool` into `1..N` shards (`ShardId`) mapped at `Volume` granularity via a replicated, versioned `ShardMap` (`ShardEpoch`); setting `N = 1` cleanly degenerates to Pool-level sharding.
   - Clients route through `ShardedMetadataRouter`, transparently refreshing cached `ShardMap` entries on `NotLeader` / `WrongShard` redirects. Cross-Volume atomic multi-shard transactions are explicitly rejected fail-closed with `FsError::CrossShardNotSupported` (`EXDEV`, `INV-025`), avoiding a distributed 2PC coordinator in this phase.

5. **Dual-Topology `DistributedDataPlane` (`ST-014`) & Fenced GC (Stage 7B):**
   - Implement `SharedObjectDataPlane` over Stage 6 `OpenDalBlobStore` ([ADR-0017](./0017-stage-6-remote-storage-and-advanced-optimization.md)) with bounded per-node read caching and `FencingToken`-scoped staging paths (`Data-First, Metadata-Second`, `INV-003`).
   - Implement `QuorumChunkDataPlane` providing $W$-of-$N$ quorum writes (`W > N/2`), BLAKE3 integrity verification on read/write, shard-aware replica placement, read failover, and optional background/inline read-repair.
   - Enforce **Fenced GC**: transitioning `Retired -> Reclaimable -> Deleted` and reclaiming remote objects or quorum chunks requires a valid shard leader/lease `FencingToken` and zero active `ReaderPin`s (`INV-009`, `INV-022`, `INV-023`).

6. **Bidirectional Sync (`SYN-009`), Cross-Device Conflict Merge (`SYN-010`/`VER-012`), & `AutoSyncScheduler` (Stage 7B):**
   - Extend `crates/fs-sync` with `BidirectionalSyncEngine` using `LogicalLineageId`, `Commit` DAG LCA, and `SyncAnchor`s to classify peer states (`InSync`, `FastForwardLocal`, `FastForwardRemote`, `Diverged`).
   - On divergence, run 3-way merge through the Stage 5 pluggable `MergeDriver` chain ([ADR-0016](./0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)): automatically publish a multi-parent merge commit when zero conflicts remain, and default to `FailAndStage` on any conflict—persisting a `StagedMergeSession` for operator/agent resolution while leaving both peer heads intact (`INV-015`, `INV-016`). Support explicit `ConflictPolicy` overrides (`FailAndStage`, `AutoMergeOrStage`, `OursWins`, `TheirsWins`, `DuplicateConflictCopy`).
   - Provide `AutoSyncScheduler` (`SYN-011`) triggered by `Interval` or `ChangeFeedHub` events with bounded debounce, exponential backoff, rate/concurrency caps, and distributed `BranchLease` coordination.

## Consequences

- Completes Stage C -> Stage D (`ST-014`, `SYN-009`–`SYN-011`, `VER-012`) while preserving zero network/Raft overhead in Standalone/Embedded modes and full Stage 0–6 backward compatibility.
- Preserves `fs-core` dependency purity and `BackendCapabilities` honesty (`INV-025`): single-node backends reject distributed operations explicitly, and cross-Volume atomic transactions return `EXDEV` rather than silently splitting atomicity.
- Constrains membership reconfiguration to single-step changes; automatic dynamic shard splitting/rebalancing and cross-shard distributed 2PC remain deferred until workload evidence requires them.
- Enables deterministic offline verification of symmetric/asymmetric network partitions, split-brain fencing, lease expiration, dropped-ack `Unknown` recovery, Raft/storage failover, and multi-client linearizability in `tests/stage7_exit_gate`.