# Stage 7A Remote Metadata Backend, Per-Branch Lease/Fencing, and Durable Unknown Protocol

**Ticket ID:** T0002
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 2), [ADR-0010](../../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Deliver Stage 7A (Stage C): scaffold `crates/fs-cluster` with dual `ClusterTransport` (deterministic fault-injectable in-process transport + `axum`/`tokio` HTTP/JSON & length-prefixed binary loopback transport), per-`Branch` `LeaseManager` + monotonic `FencingToken`, bounded `MutationPlan` validation, `RemoteMetadataBackend` implementing `MetadataStore`, and durable `OperationId` / lease state inside `Route D`'s `WalOp` log & checkpoint (`INV-024`, `INV-029`).

## Affected Surfaces

- `Cargo.toml` & `crates/fs-cluster/` (new workspace crate): `transport/` (`ClusterTransport`, `InMemoryFaultTransport`, `HttpClusterTransport`), `lease.rs` (`LeaseManager`), `remote_meta.rs` (`RemoteMetadataBackend` + server handler).
- `crates/fs-storage/src/metadata/route_d.rs`: Persist bounded `OperationId -> (payload_digest, CommitOutcome)` idempotency records and `BranchLease` records in `WalOp` + periodic checkpoint snapshots so `lookup_operation` survives restarts (`INV-024`).

## Approach

- Reuse workspace `axum` and `tokio` over HTTP/1.1 + JSON control envelopes and length-prefixed binary frames (zero `protoc`/`tonic` build dependencies).
- Enforce `MutationBounds` (`max_ops`, `max_bytes`, `max_duration_ms`) upfront before execution (`ADR-0010`).
- Validate `(LeaseId, FencingToken)` server-side on every mutating metadata RPC; stale/expired tokens fail closed with `FsError::StaleLease` and trigger client dirty-buffer invalidation (`INV-029`).
- On `CommitOutcome::Unknown` (e.g., dropped response ack), `RemoteMetadataBackend` queries `lookup_operation(op_id, payload_digest)` rather than blindly retrying non-idempotent writes, and rejects mismatched digests (`INV-024`).

## Dependencies and Coordination

- **Blocked by:** `T0001`.
- **Blocks:** `T0003`, `T0005`.
- **Coordination risks:** Registers `crates/fs-cluster` in root `Cargo.toml` and defines the `ClusterTransport` envelope enum consumed by `T0003`–`T0005`.

## Acceptance

- [x] `crates/fs-cluster` compiles cleanly with both `InMemoryFaultTransport` and `HttpClusterTransport` (zero `protoc`/`tonic` dependencies).
- [x] Restarting `Route D` after WAL replay or checkpoint reload preserves `OperationId` records so `lookup_operation` resolves `Unknown` outcomes identically while rejecting digest mismatches (`INV-024`).
- [x] Expired/revoked/superseded `FencingToken` mutations return `FsError::StaleLease`, discard dirty client buffers, and oversized `MutationPlan`s fail atomically (`INV-004`, `INV-029`).

## Out of Scope

- Multi-node Raft consensus replication (`T0003`), Volume sharding (`T0004`), and quorum chunk replication (`T0005`).