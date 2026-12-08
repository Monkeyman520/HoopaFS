# Sans-I/O Raft HA Consensus Over Route D WAL

**Ticket ID:** T0003
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 3), [ADR-0008](../../adr/0008-freeze-tiered-metadata-engine.md), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Implement a self-contained deterministic Sans-I/O Raft consensus core (`RaftMetadataGroup`) in `crates/fs-cluster/src/raft/` replicating `Route D`'s deterministic `WalOp` state machine (including `OperationId` idempotency and `BranchLease` records) across cluster nodes with durable log/hard-state, `PreVote`, `AppendEntries`, checkpoint-backed `InstallSnapshot`, `ReadIndex` / leader-lease linearizable reads, and single-step membership changes.

## Affected Surfaces

- `crates/fs-cluster/src/raft/`: Sans-I/O Raft state machine (`core.rs`, `log.rs`, `snapshot.rs`, `driver.rs`) driving `Route D` `WalOp` application and checkpoint export/import.
- `crates/fs-storage/src/metadata/route_d.rs`: Expose deterministic `WalOp` encode/apply and checkpoint snapshot export/install hooks needed by `RaftMetadataGroup` without breaking standalone `Route D` behavior.

## Approach

- Keep the Raft core strictly Sans-I/O (`step(RaftEvent) -> Vec<RaftAction>`) so simulated ticks and real Tokio timers drive identical transition logic.
- Tie `BranchLease` `FencingToken` issuance to Raft term/index so leadership changes monotonically fence superseded writers and preserve `OperationId` idempotency across failover (`INV-024`, `INV-029`).
- Support `ReadConsistency::Linearizable` (`ReadIndex` quorum heartbeat confirmation), `LeaseRead`, and `BoundedStale` follower reads.
- Implement single-step membership add/remove and checkpoint-based `InstallSnapshot` when a follower's next index precedes log compaction (`INV-004`).

## Dependencies and Coordination

- **Blocked by:** `T0002`.
- **Blocks:** `T0004`, `T0005`.
- **Coordination risks:** Owns `crates/fs-cluster/src/raft/` and coordinates snapshot hook signatures on `Route D` cleanly without altering standalone `Route D` WAL format compatibility.

## Acceptance

- [x] Deterministic Sans-I/O simulation tests verify `ElectionSafety`, `LogMatching`, and `LeaderCompleteness` across 3-node and 5-node clusters under `PreVote`, message reordering, and crashes.
- [x] `InstallSnapshot` catches up a lagging/rejoined follower past compacted log prefixes to an identical state hash using `Route D` checkpoint snapshots.
- [x] Leader failover preserves committed `OperationId` records (`lookup_operation` returns `Committed` after dropped ack `Unknown`) and monotonically increases `FencingToken`s (`INV-024`, `INV-029`).

## Out of Scope

- Joint consensus (`C_old,new`) configuration changes, multi-shard `ShardMap` routing (`T0004`), and distributed data plane (`T0005`).