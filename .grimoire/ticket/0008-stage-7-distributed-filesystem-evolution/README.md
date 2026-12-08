# Stage 7: Distributed Filesystem Evolution (Stage C -> Stage D)

**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Ticket folder:** `.grimoire/ticket/0008-stage-7-distributed-filesystem-evolution/`

## Overview

Decompose Stage 7 (`Phase 6 · P2`, Stage C -> Stage D) into an acyclic wave-executable slice set delivering `ST-014` (Remote Metadata Backend, per-Branch `Lease`/`FencingToken`, durable `OperationId` `Unknown` protocol, Sans-I/O Raft HA over `Route D` `WalOp`, Volume-granular `ShardMap` sharding, dual-topology `DistributedDataPlane`, and Fenced GC) and `SYN-009`–`SYN-011` / `VER-012` (Bidirectional Sync, cross-device conflict merge, and `AutoSyncScheduler`), integrated into `fs-server`/`fs-cli` and verified by `tests/stage7_exit_gate` without regressing standalone zero-overhead guarantees.

## Delivery Surfaces

- `crates/fs-core`: Stage 7 pure contracts (`BackendCapabilities` extensions, `LeaseId`, `FencingToken`, `LeaseGrant`, `ShardId`, `ShardEpoch`, `ShardMapEntry`, `ReadConsistency`, `MutationBounds`, `ConflictPolicy`, `AutoSyncPolicy`, `FsError` distributed variants).
- `crates/fs-storage`: Durable `OperationId` idempotency and lease/fencing WAL/checkpoint persistence in `Route D`; `fs-storage::builder` cluster wiring.
- `crates/fs-cluster` (new workspace crate): `ClusterTransport` (`InMemoryFaultTransport` + `axum`/`tokio` HTTP/JSON & length-prefixed binary loopback transport), `LeaseManager`, `RemoteMetadataBackend`, Sans-I/O `RaftMetadataGroup`, `ShardMap` & `ShardedMetadataRouter`, `SharedObjectDataPlane`, `QuorumChunkDataPlane`, and `FencedGc`.
- `crates/fs-sync`: `BidirectionalSyncEngine` (`SYN-009`, `SYN-010`, `VER-012`), `ConflictPolicy` resolution, and `AutoSyncScheduler` (`SYN-011`).
- `crates/fs-server` & `crates/fs-cli`: Cluster node HTTP/MCP endpoints and `cluster`/`lease`/`shard`/`sync bidirectional`/`auto-sync` CLI subcommands.
- `tests/stage7_exit_gate` & `docs/STAGE-7-REPORT.md`: Network partition, lease expiry, leader/storage failover, multi-client linearizability, and Stage 0–6 non-regression gate.

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | `RemoteMetadataBackend`, `LeaseManager`, and `Route D` durable op-table persistence depend on frozen `fs-core` lease, fencing, capability, and `FsError` contracts |
| T0001 | T0006 | `BidirectionalSyncEngine` and `AutoSyncScheduler` depend on frozen `ConflictPolicy`, `AutoSyncPolicy`, and `StaleLease` contracts |
| T0002 | T0003 | Sans-I/O `RaftMetadataGroup` requires `ClusterTransport`, `LeaseManager`, and `Route D` durable `OperationId`/lease `WalOp` state machine hooks |
| T0003 | T0004 | `ShardMap` replication, `NotLeader`/`WrongShard` routing, and cluster-wide `BranchEpoch` invalidation require working `RaftMetadataGroup` consensus and `ReadIndex` |
| T0002 | T0005 | `DistributedDataPlane` (`SharedObjectDataPlane`, `QuorumChunkDataPlane`, `FencedGc`) requires `ClusterTransport` and `LeaseManager`/`FencingToken` validation |
| T0003 | T0005 | `FencedGc` and shard-aware replica placement depend on Raft-replicated shard/object/lease state |
| T0004 | T0007 | Daemon and CLI cluster endpoints integrate `ShardedMetadataRouter` and multi-client linearizable coherence |
| T0005 | T0007 | Daemon and CLI cluster endpoints expose `DistributedDataPlane` quorum/shared topology and Fenced GC controls |
| T0006 | T0007 | Daemon and CLI expose `BidirectionalSyncEngine` and `AutoSyncScheduler` endpoints/commands |
| T0007 | T0008 | Stage 7 Exit Gate E2E suite verifies the fully integrated cluster daemon, CLI, data/metadata planes, and standalone non-regression |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0002, T0003, T0004, T0005 | Shared `crates/fs-cluster` module boundaries (`lib.rs`, `Cargo.toml`, transport RPC schema) | `T0002` scaffolds `crates/fs-cluster` and `ClusterTransport` envelope enum; `T0003` owns `src/raft/`, `T0004` owns `src/shard/`, `T0005` owns `src/dataplane/` and `src/gc.rs` |
| T0002, T0006 | Both depend on `T0001` and run concurrently in Wave 1 | `T0002` touches `fs-storage/src/metadata/route_d.rs` and `fs-cluster`; `T0006` touches only `crates/fs-sync` |
| T0004, T0005 | Both run in Wave 3 and interact with `LeaseManager` + `RaftMetadataGroup` | `T0004` owns metadata routing/cache coherence (`MetadataStore` surface); `T0005` owns blob replication & GC (`BlobStore` surface) |
| T0001, T0007 | Workspace `Cargo.toml` member registration (`fs-cluster`) | `T0002` registers `crates/fs-cluster` in root `Cargo.toml`; `T0007` wires `fs-cluster` into `fs-storage`, `fs-server`, and `fs-cli` |

## Recommended Order

1. **Wave 0 (`T0001`):** Land pure `fs-core` Stage 7 contracts (`BackendCapabilities`, `LeaseId`, `FencingToken`, `ShardId`, `ShardEpoch`, `ConflictPolicy`, `AutoSyncPolicy`, `FsError` variants) with zero external runtime/network deps.
2. **Parallel Wave 1 (`T0002` || `T0006`):**
   - `T0002`: Stage 7A `Route D` durable `OperationId`/lease `WalOp` persistence, `crates/fs-cluster` scaffold, `ClusterTransport` (in-memory fault + `axum`/tokio loopback), `LeaseManager`, and `RemoteMetadataBackend`.
   - `T0006`: `BidirectionalSyncEngine` (`SYN-009`, `SYN-010`, `VER-012`), `ConflictPolicy` matrix, and bounded `AutoSyncScheduler` (`SYN-011`) in `crates/fs-sync`.
3. **Wave 2 (`T0003`):** Self-contained Sans-I/O `RaftMetadataGroup` over `Route D` `WalOp` + checkpoint `InstallSnapshot` + `ReadIndex` + single-step membership.
4. **Parallel Wave 3 (`T0004` || `T0005`):**
   - `T0004`: Replicated `ShardMap` (`1..N` shards/Pool), `ShardedMetadataRouter` (`NotLeader`/`WrongShard` refresh, `EXDEV` cross-Volume reject), and multi-client coherence & `ESTALE` rollback invalidation.
   - `T0005`: Dual-topology `DistributedDataPlane` (`SharedObjectDataPlane` + `QuorumChunkDataPlane` $W$-of-$N$ BLAKE3) and `FencedGc` (`INV-003`, `INV-009`, `INV-022`, `INV-023`).
5. **Wave 4 (`T0007`):** Integrate `fs-cluster` and Stage 7 `fs-sync` into `fs-storage::builder`, `fs-server` (HTTP/MCP cluster mode), and `fs-cli`, preserving zero-overhead standalone pools.
6. **Wave 5 (`T0008`):** Execute `tests/stage7_exit_gate` (partitions, lease expiry, `Unknown` failover, leader/storage failover, multi-client linearizability, bidirectional convergence, Stage 0–6 non-regression) and publish `docs/STAGE-7-REPORT.md`.

## Ticket Index

| Ticket | Status | Track | File | Outcome |
| --- | --- | --- | --- | --- |
| T0001 | Done | Shared | [T0001-core-stage7-distributed-lease-fencing-shard-and-sync-contracts.md](./T0001-core-stage7-distributed-lease-fencing-shard-and-sync-contracts.md) | Pure `fs-core` Stage 7 distributed capabilities, lease/fencing, shard, sync policy, and error contracts (`INV-025`) |
| T0002 | Done | 7A Remote | [T0002-stage7a-remote-metadata-lease-fencing-and-durable-unknown-protocol.md](./T0002-stage7a-remote-metadata-lease-fencing-and-durable-unknown-protocol.md) | `crates/fs-cluster` `ClusterTransport`, `LeaseManager`, `RemoteMetadataBackend`, and `Route D` durable `OperationId` table (`INV-024`, `INV-029`) |
| T0003 | Done | 7B Raft HA | [T0003-sans-io-raft-ha-consensus-over-route-d-wal.md](./T0003-sans-io-raft-ha-consensus-over-route-d-wal.md) | Deterministic Sans-I/O `RaftMetadataGroup` (`PreVote`, `AppendEntries`, checkpoint `InstallSnapshot`, `ReadIndex`, membership) over `Route D` `WalOp` |
| T0004 | Done | 7B Sharding | [T0004-volume-sharding-shard-map-router-and-multi-client-coherence.md](./T0004-volume-sharding-shard-map-router-and-multi-client-coherence.md) | Replicated `ShardMap` (`1..N` shards/Pool), `ShardedMetadataRouter` (`EXDEV` cross-Volume), and multi-client linearizability/`ESTALE` invalidation |
| T0005 | Done | 7B Data Plane | [T0005-distributed-data-plane-shared-object-quorum-chunk-and-fenced-gc.md](./T0005-distributed-data-plane-shared-object-quorum-chunk-and-fenced-gc.md) | `SharedObjectDataPlane`, `QuorumChunkDataPlane` ($W$-of-$N$ BLAKE3 failover/read-repair), and `FencedGc` (`INV-003`, `INV-009`, `INV-022`, `INV-023`) |
| T0006 | Done | 7B Sync | [T0006-bidirectional-sync-cross-device-conflict-merge-and-auto-sync.md](./T0006-bidirectional-sync-cross-device-conflict-merge-and-auto-sync.md) | `BidirectionalSyncEngine` (`SYN-009`, `SYN-010`, `VER-012`), `ConflictPolicy` resolution, and bounded `AutoSyncScheduler` (`SYN-011`) |
| T0007 | Done | Converge | [T0007-daemon-cluster-mode-http-mcp-and-cli-stage7-integration.md](./T0007-daemon-cluster-mode-http-mcp-and-cli-stage7-integration.md) | `fs-storage::builder`, `fs-server` (cluster HTTP/MCP), and `fs-cli` Stage 7 integration with zero standalone regression |
| T0008 | Done | Exit Gate | [T0008-stage-7-exit-gate-partitions-failover-consistency-and-report.md](./T0008-stage-7-exit-gate-partitions-failover-consistency-and-report.md) | `tests/stage7_exit_gate` partition/lease/failover/linearizability/sync suite, Stage 0–6 regression, and `docs/STAGE-7-REPORT.md` |