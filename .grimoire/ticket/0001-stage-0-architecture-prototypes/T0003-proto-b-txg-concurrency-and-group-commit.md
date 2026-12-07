# Prototype B: Single Pool Writer, Parallel Prepare, Group Commit, and TXG Barrier

**Ticket ID:** T0003
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Validate single-writer Pool concurrency using `Parallel Prepare + Optimistic Validation + Short Commit + Group Commit` and the TXG state machine with `fsync` barriers so non-conflicting multi-worker mutations scale without spurious `Branch HEAD` conflicts or broken durability ordering.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-txg`)
- `prototypes/proto-txg/` (`prepare`, `validator`, `group_commit`, `txg_barrier`, `fairness`, `benches`)

## Approach

- Implement parallel worker preparation constructing bounded `MutationPlan`s outside the Pool Writer lock, followed by short-commit optimistic validation checking fine-grained read sets and structural predicates (non-existent dentry, `rmdir` empty-dir predicate, `rename` ancestor-cycle prevention) rather than failing on unrelated `Branch HEAD` bumps.
- Support intra-batch visibility inside `Group Commit` so sequential operations in the same commit batch see prior committed state.
- Implement TXG (`Open -> Quiescing -> Syncing -> Committed / Failed -> Retired`) with monotonic `DurableState` prefix per branch (`INV-020`), ensuring failed TXG groups block dependent successor groups from advancing, plus per-workspace fairness throttling.
- Benchmark `1 / 4 / 16 / 64` concurrent workers measuring throughput, `P99`, queue wait latency, and conflict/retry rates under disjoint writes vs structural contention.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`TxgCoordinator` / `MutationPlan` / harness in `proto-common`).
- **Blocks:** `T0006` (Prototype D atomic `apply_batch` and checkpoint promotion), `T0009` (Prototype H remote transaction simulation), `T0010` (Freeze Gate).
- **Coordination risks:** Ensure `TxgCoordinator` trait stays generic over `MetadataEngine` so Wave 0B does not couple to one Prototype A candidate.

## Acceptance

- [ ] Concurrent disjoint-file workers on the same `Branch` commit via `Group Commit` with zero spurious `Branch HEAD` aborts, while concurrent `rmdir`/non-empty and `rename`-cycle races abort/retry cleanly (`INV-002`, `INV-004`).
- [ ] Injected IO/sync failure on an earlier TXG blocks dependent successor TXG commits and `fsync` calls from returning success prematurely (`INV-020`).
- [ ] Fairness test proves one saturated writer workspace does not starve concurrent low-rate workspaces.
- [ ] Tiered worker-scaling benchmark (`1 / 4 / 16 / 64` workers) produces reproducible throughput, `P99`, queue-delay, and retry-rate JSON + Markdown reports.

## Out of Scope

- Distributed multi-node transaction coordinators, Raft, or cross-pool distributed two-phase commit.
