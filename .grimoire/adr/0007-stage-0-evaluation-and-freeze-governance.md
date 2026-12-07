# Stage 0 Prototype Evaluation and Technology Selection Freeze Governance

**Status:** Completed
**Date:** 2026-12-07

## Context

Architecture Baseline v0.3 leaves several foundational implementation choices explicitly open pending empirical evidence:
- 4-way metadata index architecture (`Logical MVCC` vs `CoW Tree` vs `Mutable Head` vs `Arc In-Memory Persistent Tree + Sequential WAL`) across `Memory` / `redb` / `SQLite` (v0.3 ADR-011, ADR-013, ADR-047, ADR-064).
- Data layout thresholds (`Inline`, `Chunk`, `Pack Segment` size) and `LiveImage` layout (`redb` strict inline vs Dual-Region container) (v0.3 ADR-065).
- Linux FUSE crate choice (`fuser` vs `fuse3`) and coherence modes (`Strict` / `Balanced` / `Exclusive`).

At the same time, CONSTITUTION Article 4 forbids claiming unverified absolute OPS/throughput numbers or comparing across unequal durability levels, and User decisions A3–A5 establish platform verification boundaries, the metadata freeze rubric, and benchmark tiers.

## Decision

1. **Two-Wave Prototype Gate:** Stage 0 runs in two waves under `prototypes/` without a business protocol shell: **Stage 0A** (`A: Metadata 4-way`, `B: TXG/Group Commit`, `C: Pack vs Dir & Single-File`, `F: Fault Injection/GC/ESTALE`) locks core storage/recovery contracts first, followed by parallel **Stage 0B** (`D: Agent Checkpoint/Batch`, `E: Handle/Vectored/FUSE`, `G: Portable Image Merkle`, `H: Remote Sim`) and final freeze.
2. **Metadata Freeze Rubric (AI Agent Priority, Tiered Verdict Allowed):** Selection prioritizes AI Agent and coding workspace workloads (fast fork/checkpoint, low P99 tail latency, low branch-depth read amplification). A tiered/hybrid freeze verdict is explicitly permitted (e.g., Route D in-memory persistent tree + sequential WAL for hot workspaces within RAM, paired with `redb` for beyond-RAM datasets or single-file `LiveImage`) if no single engine dominates across all criteria.
3. **Platform Verification Boundary (Prototype E):** Cross-platform/Windows executes Core Handle Fast Path, Vectored IO (`readv`/`writev`), and Native OS FS comparison natively; Linux FUSE (`fuser`/`fuse3`) is gated behind `#[cfg(target_os = "linux")]` and verified in WSL2/Linux.
4. **Tiered Reproducible Benchmark & Fairness Policy:** Benchmarks use a **CI Fast Tier** (1K–10K files, 100 workspaces/snapshots) and a **Decision Tier** (100K small files for Pack vs Dir, 100K–1M metadata entries, branch depth 1–64, concurrency 1–64 workers, 64–256 MiB files/images), comparing internal prototypes and host Native OS FS without external AgentFS/JuiceFS dependencies. All measurements MUST be grouped by durability semantics (`Volatile`, `Writeback`, `Durable`) and emit machine-readable raw data + reproduction commands.
5. **Freeze Output:** Unresolved engine and threshold decisions MUST NOT be guessed ahead of Stage 0 results; upon completion of Stage 0, final selections will be recorded as superseding/final freeze ADRs (`0008+`) and baseline thresholds written into repository `CONSTITUTION.md`.

## Consequences

- Guarantees every Phase 1 kernel architecture commitment is backed by reproducible latency, amplification, memory, and fault-injection evidence.
- Accommodates Windows host development seamlessly while still gating Linux FUSE on real kernel execution via WSL2.
- Defers final production engine and parameter lock-in until Stage 0 exit ticket (`T0010`) completes.
