# P0 Scope Convergence, Pack-First Local Storage, and Wave Delivery

**Status:** Proposed
**Date:** 2026-12-07

## Context

Baseline v0.2 placed `Hardlink` (`FS-009`), `Passthrough Provider`, `IOPS/bandwidth quotas` (`SEC-008`), and simultaneous multi-protocol delivery inside P0, while relying on `Local Directory Blob Backend` (`ST-004`) for initial persistence and deferring `Pack/Segment` (`ST-011`) to P1.

Under AI Agent and repository workloads (such as `.git/objects` or `node_modules` with 100K+ small files), storing one host file per immutable blob exhausts host inodes and triggers heavy `fsync` latency. Meanwhile, `Hardlink`, `Passthrough`, and `IOPS` throttling add high cross-layer complexity (`nlink` consistency, `openat2`/TOCTOU security, hot-path throttling jitter) before the core engine is proven. (v0.3 ADR-007, ADR-017, ADR-038, ADR-041, ADR-065; CONSTITUTION Articles 3 & 4).

## Decision

1. **P0 Provider & POSIX Convergence:** P0 delivers `Managed` and Frozen-Lower `Overlay` (with `Extent Copy-up` as core mechanism and `Full Copy-up` fallback). `Hardlink` (`FS-009`), `Passthrough Provider`, and `IOPS/bandwidth quota` (`SEC-008`) are deferred to P1 / Phase 2.5. Unsupported POSIX operations (including `link()` in P0, `nlink = 1` retained) MUST return explicit `ENOTSUP` and never silently succeed.
2. **Pack-First Local Persistence:** `Log-Structured Pack / Segment Backend` (`ST-011`) is promoted to the primary P0 local persistent data backend; `Local Directory Blob Backend` (`ST-004`) is demoted to a debug/comparison backend.
3. **Two-Wave Stage 0 Gate & Protocol Sequencing:** Stage 0 executes in two waves—**Stage 0A** (`A/B/C/F`) to freeze core metadata, transaction, data layout, and recovery contracts, followed by **Stage 0B** (`D/E/G/H`) and final freeze—before Phase 1 kernel work begins. Protocol adapters integrate sequentially (`Native API/CLI` -> `MCP` -> `Linux FUSE` -> `HTTP`) only after core kernel invariants pass.

## Consequences

- Eliminates host-inode explosion and small-file `fsync` bottlenecks in P0 while reusing Hybrid GC and Compaction for segment reclamation.
- Reduces P0 security and POSIX edge-case surface without closing off P1 evolution (`nlink` field and `Passthrough` trait remain reserved).
- Requires Stage 0 Prototype C and Prototype F to empirically validate Pack vs Directory and Pack Compaction safety under fault injection before freezing thresholds.
