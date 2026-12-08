# Distributed Data Plane (Shared Object, Quorum Chunk) and Fenced GC

**Ticket ID:** T0005
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 5), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Implement the Stage 7B dual-topology `DistributedDataPlane` (`ST-014` Data) behind `fs_core::BlobStore`—combining `SharedObjectDataPlane` (`OpenDalBlobStore` + bounded per-node read cache + `FencingToken`-scoped staging paths) and `QuorumChunkDataPlane` ($W$-of-$N$ quorum writes, BLAKE3 digest checks, shard-aware replica placement, read failover/read-repair)—paired with distributed `FencedGc` (`INV-003`, `INV-009`, `INV-022`, `INV-023`).

## Affected Surfaces

- `crates/fs-cluster/src/dataplane/`: `SharedObjectDataPlane`, `QuorumChunkDataPlane`, node chunk store RPC handlers, and bounded per-node read cache.
- `crates/fs-cluster/src/gc.rs`: Distributed `FencedGc` coordinator enforcing lease/`FencingToken` validation and `ReaderPin` coordination across replicas and object stores.

## Approach

- Enforce `Data-First, Metadata-Second` (`INV-003`): stage data under `FencingToken`-scoped keys or $W$-of-$N$ quorum replicas (`W > N/2`) with BLAKE3 verification before metadata commit.
- On `QuorumChunkDataPlane` read failures or 1-byte BLAKE3 mismatches, fail over to healthy replicas and perform optional read-repair; return `FsError::QuorumUnavailable` when live replicas drop below $W$.
- Require a valid shard lease/`FencingToken` and zero active `ReaderPin`s before `FencedGc` executes `Retired -> Reclaimable -> Deleted` or reclaims orphan staged blobs (`INV-009`, `INV-022`, `INV-023`).

## Dependencies and Coordination

- **Blocked by:** `T0002`, `T0003`.
- **Blocks:** `T0007`.
- **Coordination risks:** Runs in parallel with `T0004` in Wave 3; `T0005` owns `crates/fs-cluster/src/dataplane/` and `src/gc.rs` while `T0004` owns `src/shard/` and `src/coherence.rs`.

## Acceptance

- [x] `SharedObjectDataPlane` isolates fenced writers via `FencingToken`-scoped staging paths and cleans orphan staged objects without touching `Published` blobs (`INV-003`).
- [x] `QuorumChunkDataPlane` (`W = 2, N = 3`) survives 1-node loss or silent 1-byte corruption via BLAKE3 verification + replica failover/read-repair and rejects `< W` writes with `FsError::QuorumUnavailable`.
- [x] `FencedGc` blocks stale-lease deletion (`FsError::StaleLease`) and preserves `ReaderPin`-protected chunks until pin release (`INV-009`, `INV-022`, `INV-023`).

## Out of Scope

- Cross-datacenter erasure coding or RDMA chunk transport.