# Custom Metadata Engine Evaluation Prototype (`ST-013`)

**Ticket ID:** T0007
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 8), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Build an isolated experimental `ST-013` `MetadataStore` prototype and execute a reproducible, same-durability comparative benchmark (`Volatile`, `Writeback`, `Durable`) against production `RouteD` (WAL + Checkpoint) and `RouteC` (`redb`) across 100K–1M files, cold-volume memory pressure, and 1–64 concurrent workers, producing a quantitative **Build vs Defer** decision artifact without replacing production metadata engines in Stage 6.

## Affected Surfaces

- `prototypes/proto-meta-eval/` (or dedicated `prototypes/` benchmark crate excluded from production runtime crates): Implement experimental custom `MetadataStore` prototype (e.g., disk-backed CoW B+Tree / LSM-assisted page store with WAL) passing core `MetadataStore` invariant tests (`INV-001`–`006`, `INV-019`, `INV-029`).
- `benchmarks/` & `docs/benchmarks/stage-6/`: Add reproducible `ST-013` benchmark harness capturing hardware/OS metadata, seed, `N >= 3` runs, `P50`/`P95`/`P99`/`P999` latency, memory RSS, write amplification, cold-volume startup/eviction behavior, and crash recovery latency.

## Approach

- Enforce `BENCHMARK.md` §1 fairness rules strictly: align `Volatile`, `Writeback`, and `Durable` (`fsync`) modes identically across `RouteD`, `RouteC`, and `ST-013`, and verify all `INV` property tests before collecting benchmark numbers.
- Keep `ST-013` cleanly isolated from `crates/fs-storage` production builders unless and until a future ADR promotes it based on clear empirical wins.

## Dependencies and Coordination

- **Blocked by:** `T0001` (frozen Stage 6 `MetadataStore` / `BackendCapabilities` contracts).
- **Blocks:** `T0009` (Stage 6 Exit Gate report incorporates the `ST-013` Build-vs-Defer decision).
- **Coordination risks:** Isolated in `prototypes/` and `docs/benchmarks/stage-6/`; zero conflict with Wave 1/2 `crates/` tickets.

## Acceptance

- [ ] `ST-013` prototype passes `MetadataStore` correctness and crash-recovery invariant tests before benchmarking.
- [ ] Comparative benchmark outputs reproducible JSON + Markdown tables comparing `RouteD`, `RouteC`, and `ST-013` under identical durability modes across 100K–1M file / cold-volume / multi-worker gradients.
- [ ] Formal **Build vs Defer** decision summary documents measured memory RSS, `P99` tail latency, write amplification, and crash recovery trade-offs.

## Out of Scope

- Replacing `RouteD` or `RouteC` in `crates/fs-storage::builder` during Stage 6.
