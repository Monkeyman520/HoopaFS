# Prototype A: Four-Way Metadata Engine Comparison

**Ticket ID:** T0002
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Implement and compare all four candidate metadata indexing architectures behind the shared `MetadataEngine` seam (`Logical MVCC`, `Persistent CoW Tree`, `Mutable Head + Snapshot Index`, and `Arc In-Memory Persistent Tree + Sequential WAL`) across `Memory`, `redb`, and `SQLite`, producing conformance and performance evidence for the metadata freeze decision.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-meta`)
- `prototypes/proto-meta/` (`mvcc`, `cow_tree`, `mutable_head`, `mem_tree_wal`, `conformance`, `benches`)

## Approach

- Implement Route A (`Logical MVCC` on `Memory`, `redb`, `SQLite` separating `WAL NORMAL` vs `WAL FULL`), Route B (`Persistent CoW Tree` on `Memory`, `redb`), Route C (`Mutable Head + Snapshot Index` on `Memory`, `redb`), and Route D (`Arc` path-copied in-memory B-Tree/HAMT + binary CRC32C append WAL + periodic Checkpoint).
- Share one `proptest` + conformance test suite verifying `INV-001`, `INV-002`, `INV-004`, `INV-005`, `INV-006`, and `INV-019` across all 4 engines and backends.
- Run tiered benchmarks (`CI Fast`: 1K–10K entries, 100 snapshots/branches; `Decision`: 100K–1M entries, branch depth `1 / 4 / 16 / 64`) grouped by durability (`Volatile`, `Writeback`, `Durable`) measuring point/range/`readdir`-cookie/create/unlink/rename OPS & `P50/P95/P99/P999`, branch-depth read amplification, write/DB-page amplification, space amplification, RAM per inode/branch, snapshot/clone latency, and WAL/crash recovery replay time.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`MetadataEngine` seam and tiered benchmark harness).
- **Blocks:** `T0006` (Prototype D depends on metadata engine semantics for Lazy Fork/checkpoints), `T0010` (Freeze Gate).
- **Coordination risks:** Do not mix durability tiers (`SQLite NORMAL` vs `redb fsync` vs `Memory`) in single comparative conclusions ([ADR-0007](../../adr/0007-stage-0-evaluation-and-freeze-governance.md)).

## Acceptance

- [ ] All four routes (`A`, `B`, `C`, `D`) pass the shared conformance and `proptest` suite for `INV-001`, `INV-002`, `INV-004`, `INV-005`, `INV-006`, and `INV-019`.
- [ ] Route D survives simulated power-loss WAL truncation/reopen without violating committed snapshot/active invariants and reports exact replay duration.
- [ ] Reproducible JSON + Markdown results exist for both `--tier ci-fast` and `--tier decision` covering branch depths `1..64`, write/page amplification, memory/inode, and `P50/P95/P99/P999` latencies.

## Out of Scope

- Declaring the final production freeze decision (`T0010`) or building multi-pool distributed metadata sharding.
