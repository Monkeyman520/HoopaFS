# Stage 6 Exit Gate: Capability Conformance, Fault Suite, and Quantifiable Benchmark Report

**Ticket ID:** T0009
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 8, E2E 1–9), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Execute the Stage 6 Exit Gate confirming unified `BackendCapabilities` conformance across every new backend (`INV-025`), full invariant survival (`INV-003`, `INV-009`, `INV-012`, `INV-013`, `INV-014`, `INV-017`, `INV-021`–`026`, `INV-029`, `INV-031`), WSL2 `archlinux` Linux `FUSE_PASSTHROUGH` verification, and publish reproducible quantitative capacity/throughput/latency evidence in `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/`.

## Affected Surfaces

- `tests/` (Stage 6 exit gate integration & fault-injection suite): Automated E2E tests covering all 9 Spec 0007 scenarios (offline S3 mock + `FaultInjectionRemoteWrapper` `Unknown` retry, compressed+encrypted remote `.pfs` Range Read & tamper detection, ZIP/TAR traversal & overlay, loopback `NfsV3Client` & fail-closed `ExternalMountBackend`, compression/same-domain dedup/`FullEncryption` audit opt-in, hot/cold tiering under `ReaderPin`, `IO-003` quota/epoch enforcement, and Linux `FUSE_PASSTHROUGH`).
- `docs/benchmarks/stage-6/`: Raw JSON + Markdown benchmark reports (aligned strictly by durability mode per `BENCHMARK.md` §1) measuring:
  - Compression ratios & incompressible-skip overhead (`LZ4` vs `Zstd` across Pack and `.pfs`).
  - Same-security-domain dedup space savings vs non-dedup baseline.
  - Remote `.pfs` Range Read cold-start latency & bytes transferred vs full image download.
  - Hot/Cold tiering cache-hit vs cold-miss latency & `IO-003` registered-buffer throughput/allocation delta.
  - `ST-013` comparative benchmark results and **Build vs Defer** verdict from `T0007`.
- `docs/STAGE-6-REPORT.md`: Consolidated Stage 6 exit report linking capability conformance matrix, WSL2/Windows test receipts, and quantified gains.

## Approach

- Run the full workspace test suite on Windows (`cargo test --workspace`) and Linux FUSE / `FUSE_PASSTHROUGH` tests on WSL2 `archlinux`, clearly distinguishing offline mock S3 tests from optional env-gated live S3/MinIO runs and reporting honest kernel version support for `FUSE_PASSTHROUGH` (`INV-025`).
- Enforce `CONSTITUTION.md` Article 4.1: never compare `Volatile` or `Writeback` against `Durable` across engines; cite only directly measured tool outputs.

## Dependencies and Coordination

- **Blocked by:** `T0007` (`ST-013` comparative evaluation results), `T0008` (unified builder/daemon/CLI integration).
- **Blocks:** None (closes Stage 6 / Phase 5).
- **Coordination risks:** None; final verification and reporting gate.

## Acceptance

- [ ] Unified `BackendCapabilities` conformance matrix passes across `Memory`, `Pack`, `LocalDir`, `DualRegionImage`, `RedbSingleFile`, `OpenDalBlobStore`, `TieredBlobStore`, `NfsV3Client`, `ExternalMountBackend`, `PortableImageLower` (Local/HTTP/OpenDAL), `ZipFrozenLower`, and `TarFrozenLower`.
- [ ] All Stage 6 E2E & fault-injection scenarios (`Spec 0007` E2E 1–9) and existing Stage 0–5 tests pass on Windows and WSL2 `archlinux`.
- [ ] `docs/STAGE-6-REPORT.md` and `docs/benchmarks/stage-6/` exist with reproducible environment metadata and quantified capacity compression/dedup savings and throughput/latency deltas, plus the `ST-013` **Build vs Defer** conclusion.

## Out of Scope

- Phase 6 / Stage C–D distributed metadata consensus, leases, fencing, and multi-node HA.
