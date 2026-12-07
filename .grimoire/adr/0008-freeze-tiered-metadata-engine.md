# Freeze Tiered Metadata Engine: Route D Primary + Route C (`redb`) Beyond-RAM Fallback

**Status:** Accepted
**Date:** 2026-12-07

## Context

Prototype A (`proto-a-decision.md`) and Prototype B (`proto-b-decision.md`) evaluated four candidate metadata architectures behind a shared `MetadataEngine` seam (`Logical MVCC`, `Persistent CoW Tree`, `Mutable Head + Snapshot Index`, and `Arc In-Memory Persistent Tree + Sequential CRC32C WAL + Checkpoint`) across `Memory`, `redb`, and `SQLite`, plus `1–64` worker TXG concurrency. Per User A4 rubric, AI Agent and coding workspace workloads are prioritized and tiered/hybrid engine selection is permitted when justified by RAM vs beyond-RAM trade-offs.

Measured Decision Tier (`10,000` files, branch depth `1–64`, seed `20261207`):
- `D:ArcTree+WAL-Durable`: `1,827,518.8 OPS/s` depth-1 lookup, `1.07x` depth-64 read amp, `264.04 B/inode`, `2,350,712 B` written for 10K populate, `94.1 ms` WAL recovery reopen, `1.03 ms` snapshot P50.
- `B:CoWTree-redb`: `1.06x` depth-64 read amp, but `135,278,592 B` written for 10K populate (**57.5x** Route D WAL) due to double-CoW B-Tree amplification atop `redb`.
- `A:MVCC-redb` / `A:MVCC-SQLite-FULL`: `58.08x` / `51.35x` depth-64 read amplification without aggressive flattening.
- `C:MutableHead-redb`: `452,990.9 OPS/s` depth-1 lookup (fastest disk-backed point read), `8,957,952 B` written for 10K populate, but `134.77x` depth-64 read amp when walking unflattened snapshot bases.
- Prototype B (`RouteD+WAL-GroupCommit-Durable-TXG`): `26,930.7 OPS/s` at 64 concurrent workers (avg batch `63.16`, `0%` spurious conflict) vs `807.6 OPS/s` for unbatched per-op `fsync` (**33.3x speedup**).

## Decision

1. **Primary Engine (Hot / Within-RAM Workspaces):** Freeze **Route D (`Arc` path-copied In-Memory Persistent B-Tree + Sequential `CRC32C` WAL + Periodic Checkpoint + TXG Group Commit)** as the primary Phase 1 metadata engine for AI Agent and coding workspaces.
2. **Beyond-RAM / Cold Volume Fallback:** Freeze **Route C (`Mutable Head + Snapshot Index` on `redb`) paired with bounded snapshot-chain flattening** for volumes exceeding host RAM capacity.
3. **Rejected Primary Candidates:** Reject Route B (`CoWTree-redb`) due to `57.5x` double-CoW write amplification, and reject Route A (`MVCC`) as primary due to `51x–58x` deep-branch read amplification and complex history GC.
4. **Concurrency Model:** Freeze **Single Authoritative Pool Writer + Parallel Prepare + Fine-Grained Optimistic Validation + TXG Group Commit** (`1` batched `sync_data` per TXG group).

## Consequences

- Delivers microsecond/sub-millisecond snapshot/fork (`0.3–1.0 ms` durable, `<5 us` ephemeral checkpoint rollback in Prototype D) and `O(1)` branch-depth scaling (`~1.07x` at depth 64) for Agent workspaces.
- Requires Phase 1 to implement periodic WAL checkpointing and explicit memory-budget tracking (~`264 B/inode` + ~`448 B/forked workspace`) to spill cold volumes to Route C on `redb`.
- Supersedes the undecided metadata evaluation portion of [ADR-0007](./0007-stage-0-evaluation-and-freeze-governance.md).
