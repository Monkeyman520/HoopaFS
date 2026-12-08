# Stage 7 Exit Gate: Partitions, Lease Expiry, Failover, Concurrency, and Report

**Ticket ID:** T0008
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 9 & End-to-End Tests 1–10), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Deliver the Stage 7 Exit Gate integration suite (`tests/stage7_exit_gate`) and `docs/STAGE-7-REPORT.md`, proving cluster correctness under symmetric/asymmetric network partitions, split-brain fencing, lease expiration, dropped-ack `Unknown` failover (`INV-024`), Raft leader & quorum storage node failover, `Volume` sharding & `EXDEV` (`INV-025`), Fenced GC under `ReaderPin` (`INV-009`, `INV-022`, `INV-023`), multi-client linearizable concurrency & rollback `ESTALE` (`INV-013`, `INV-029`), bidirectional sync convergence (`INV-015`, `INV-016`), and full Stage 0–6 non-regression.

## Affected Surfaces

- `Cargo.toml` & `tests/stage7_exit_gate/`: Comprehensive deterministic fault-simulation + real loopback multi-node cluster exit gate test binary/module.
- `docs/STAGE-7-REPORT.md`: Reproducible Stage 7 verification report recording partition, failover, lease, quorum, linearizability, and bidirectional sync results.

## Approach

- Execute Scenarios 1–10 from [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) across both `InMemoryFaultTransport` (deterministic seeded partition/drop/crash matrix) and `HttpClusterTransport` (real loopback TCP multi-node cluster).
- Run `cargo test --workspace` including all Stage 0–6 exit gates to verify zero standalone regression.
- Record only directly observed test counts, timings, and environment metadata in `docs/STAGE-7-REPORT.md`.

## Dependencies and Coordination

- **Blocked by:** `T0007`.
- **Blocks:** None (final Stage 7 exit gate).
- **Coordination risks:** Owns `tests/stage7_exit_gate/` and `docs/STAGE-7-REPORT.md`; executes only after `T0007` completes integration.

## Acceptance

- [x] All Stage 7 exit-gate scenarios (symmetric/asymmetric partitions, split-brain fencing, lease expiration, `Unknown` failover `INV-024`, Raft `InstallSnapshot`, `EXDEV` cross-Volume reject `INV-025`, `QuorumChunkDataPlane` failover/read-repair, Fenced GC `INV-009`/`INV-022`/`INV-023`, multi-client linearizability & `ESTALE` `INV-013`/`INV-029`, bidirectional sync `INV-015`/`INV-016`) pass deterministically.
- [x] `cargo test --workspace` passes across all Stage 0–7 crates and exit gates with zero regressions.
- [x] `docs/STAGE-7-REPORT.md` accurately documents all observed test runs and Stage 7 readiness.

## Out of Scope

- Production deployment scripts for external Kubernetes/cloud clusters or hardware RDMA benchmarks.