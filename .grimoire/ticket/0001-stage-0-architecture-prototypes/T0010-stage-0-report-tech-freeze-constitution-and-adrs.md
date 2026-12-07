# Stage 0 Freeze Gate: Reproducible Report, Selection Freeze, `CONSTITUTION.md`, and Final ADRs

**Ticket ID:** T0010
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Consolidate all Stage 0A and Stage 0B benchmark and fault-injection evidence into a reproducible report, execute the formal technology-selection freeze (metadata engine(s), Pack/Live Image layout, threshold constants, FUSE crate), complete the repository `CONSTITUTION.md`, and record final freeze ADRs in `.grimoire/adr/`.

## Affected Surfaces

- `docs/STAGE-0-REPORT.md` and raw evidence artifacts (`docs/benchmarks/stage-0/*.json`, `*.csv`)
- `CONSTITUTION.md` (repository root, finalized with Stage 0 empirical baselines)
- `.grimoire/adr/` (final freeze ADRs `0008+`, updating/superseding provisional decisions in [ADR-0007](../../adr/0007-stage-0-evaluation-and-freeze-governance.md) as needed)

## Approach

- Collect and verify reproducible `CI Fast` + `Decision Tier` benchmark outputs and seeded fault-injection reports from `T0002`–`T0009`, recording exact Windows host and WSL2 `archlinux` specs, git commit, seeds, durability tiers, and exact reproduction commands in `docs/STAGE-0-REPORT.md`.
- Apply the settled A4 metadata freeze rubric (AI Agent / coding workspace priority; tiered/hybrid freeze allowed if RAM vs beyond-RAM trade-offs warrant it) to freeze:
  1. Production metadata engine(s) (`Logical MVCC`, `CoW Tree`, `Mutable Head`, and/or `Arc In-Memory Tree + WAL` + `redb` pairing).
  2. P0 local data layout (`Pack/Segment` vs `Directory`) and `LiveImage` layout (`redb` inline threshold vs Dual-Region Single-File Container), plus frozen `Inline`, `Chunk`, and `Pack Segment` threshold constants.
  3. Handle/Vectored IO design, Linux FUSE crate (`fuser` vs `fuse3`), and default coherence mode.
  4. `work.pfs` 64 KiB BLAKE3 Merkle validation sign-off and remote `MutationPlan` / `OperationId` constraints.
- Author `CONSTITUTION.md` at repository root combining the v0.3 constitutional governance articles with the frozen empirical baselines (preserving Article 4's rule: only report directly measured baselines).
- Write final freeze ADRs (`0008+`) in `.grimoire/adr/` citing raw measured tables/metrics from `docs/STAGE-0-REPORT.md` and linking supersession metadata cleanly.

## Dependencies and Coordination

- **Blocked by:** `T0002`, `T0003`, `T0004`, `T0005`, `T0006`, `T0007`, `T0008`, `T0009` (all 8 prototypes must produce verified evidence).
- **Blocks:** None (completes Stage 0 and unblocks Phase 1 Kernel Spec/Development).
- **Coordination risks:** Ensure every number cited in `docs/STAGE-0-REPORT.md`, `CONSTITUTION.md`, and freeze ADRs matches raw artifact files on disk and explicitly separates durability tiers (`Volatile` / `Writeback` / `Durable`).

## Acceptance

- [x] `docs/STAGE-0-REPORT.md` exists with reproducible CLI commands, hardware/WSL2 metadata, durability-grouped tables, and raw JSON/CSV links covering Prototypes A–H.
- [x] Re-running a representative smoke/decision command from `docs/STAGE-0-REPORT.md` succeeds and produces consistent pass/fail invariant results.
- [x] Repository `CONSTITUTION.md` is created/completed with all 5 articles plus frozen empirical Stage 0 baselines and zero unverified OPS claims.
- [x] Final freeze ADRs (`0008+`) in `.grimoire/adr/` formally lock the metadata engine(s), Pack/Live Image layout, inline/chunk/segment thresholds, and Linux FUSE crate selection with evidence citations.

## Out of Scope

- Writing Phase 1 production crates (`fs-core`, `fs-storage`, `fs-cli`) or archiving/deleting `prototypes/` without user approval.
