# Core Stage 7 Distributed Lease, Fencing, Shard, and Sync Contracts

**Ticket ID:** T0001
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 1), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Establish pure, zero-network-dependency Stage 7 distributed contracts in `crates/fs-core` covering `BackendCapabilities` honesty flags, `BranchLease` / `FencingToken` types, `ShardMap` / `ShardEpoch` types, `ReadConsistency` and `MutationBounds`, bidirectional `ConflictPolicy` / `AutoSyncPolicy`, and distinct `FsError` variants (`StaleLease`, `NotLeader`, `WrongShard`, `CrossShardNotSupported`, `QuorumUnavailable`).

## Affected Surfaces

- `crates/fs-core/src/profile.rs`: Add `#[serde(default)]` `BackendCapabilities` flags (`supports_remote_metadata`, `supports_leases_and_fencing`, `supports_consensus_ha`, `supports_sharding`, `supports_quorum_data`) and Stage 7 capability validation helpers rejecting unsupported distributed requirements (`INV-025`).
- `crates/fs-core/src/types.rs` & `crates/fs-core/src/traits.rs`: Define `NodeId`, `LeaseId`, `FencingToken`, `LeaseGrant`, `ShardId`, `ShardEpoch`, `ShardMapEntry`, `ReadConsistency` (`Linearizable`, `LeaseRead`, `BoundedStale`), `MutationBounds` (`max_ops`, `max_bytes`, `max_duration_ms`), `ConflictPolicy` (`FailAndStage`, `AutoMergeOrStage`, `OursWins`, `TheirsWins`, `DuplicateConflictCopy`), and `AutoSyncPolicy` (`Interval` / `ChangeFeed`, debounce, backoff, rate/concurrency caps).
- `crates/fs-core/src/error.rs`: Add `StaleLease`, `NotLeader`, `WrongShard`, `CrossShardNotSupported` (`EXDEV`), and `QuorumUnavailable` with explicit errno/code mappings.

## Approach

- Keep `crates/fs-core/Cargo.toml` free of `tokio`, `axum`, RPC, or database crates (`ADR-0001`, `CONSTITUTION.md` Art. 1 §2).
- Ensure all new fields use `#[serde(default)]` so existing Stage 1–6 pools, snapshots, and `.pfs` manifests remain backward compatible.
- Verify all single-node backends default the new distributed capability flags to `false`.

## Dependencies and Coordination

- **Blocked by:** None.
- **Blocks:** `T0002`, `T0006` (Wave 1 distributed metadata and bidirectional sync implementations consume frozen `fs-core` contracts).
- **Coordination risks:** Shared `fs-core` public exports; freeze trait and error signatures here before starting Wave 1.

## Acceptance

- [x] `cargo check -p fs-core` and `cargo test -p fs-core` pass with zero added async/network/DB dependencies in `crates/fs-core/Cargo.toml`.
- [x] Serde round-trip tests prove backward compatibility with Stage 1–6 `BackendCapabilities` and persisted metadata structs.
- [x] Capability validation tests reject distributed/HA/quorum profiles on single-node backends with `FsError::CapabilityUnsupported` (`INV-025`), and unit tests verify `StaleLease` / `CrossShardNotSupported` error mapping.

## Out of Scope

- Network transport, Raft state machine, lease server timers, quorum data replication, or bidirectional sync algorithms.