# Stage 1 Invariants, Property Testing, and Fault-Injection Exit Gate

**Ticket ID:** T0009
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Build and pass the repository-level Stage 1 exit gate (`tests/` conformance, `proptest` state machines, concurrency races, and deterministic seeded fault-injection campaigns) proving all Stage 1 `INV` invariants across every Stage 1 backend.

## Affected Surfaces

- `tests/conformance/` — Cross-backend conformance (`Memory`, `Route D + Pack`, `Route C + Pack`, `DualRegionContainer`, `redb ST-005`, `LocalDir`).
- `tests/recovery/` — Seeded `FaultInjectingDevice` crash, torn write, write reorder, bit-flip, `ENOSPC`, `Unknown` `OperationId`, GC/`ReaderPin` compaction, and `BranchEpoch` `ESTALE` suites.
- `tests/integration/` — `proptest` model-checking, `DualTrackQuota`, `Namespace`/`Capability`, `PortabilityProfile` (`INV-018`), `apply_batch` (`INV-030`), `watch_commits` (`INV-027`), and `fs-cli` E2E.

## Approach

- Parameterize tests over all Stage 1 backend matrix combinations (honoring `Capability` differences — e.g., non-durable `Memory` vs durable persistent backends, [ADR-0003](../../adr/0003-three-state-model-txg-and-data-first-durability.md)).
- Drive randomized `proptest` operation sequences (POSIX ops, `readv`/`writev`, `apply_batch`, `EphemeralTurnCheckpoint`, `Snapshot`, `Branch`, `Clone`, `Rollback`, `Open`/`Unlink`, `GC`/`Compact`) against a reference filesystem oracle.
- Run deterministic seeded fault campaigns simulating un-synced write loss, torn pages, pre-`fsync` reordering, `ENOSPC` at `95%–99%`, bit-flips, dropped commit ACKs (`Unknown`), and concurrent `Rollback` vs IO.

## Dependencies and Coordination

- **Blocked by:** `T0008` (validates the full integrated `fs-core`, `fs-storage`, Native API, and `fs-cli` stack).
- **Blocks:** None (Stage 1 completion gate unblocking Stage 2 Wave 2 integration).
- **Coordination risks:** Keep fault-injection seeds deterministic and printable on failure so any regression is immediately reproducible.

## Acceptance

- [x] `cargo test --workspace` and `cargo test --test '*'` pass across Windows (native) with 0 skipped/relaxed assertions covering Stage 1's mandatory `INV` matrix: `INV-001..006`, `INV-008..012`, single-Core `INV-013`, `INV-018` filename diagnostics, `INV-019..025`, and `INV-027..030`.
- [x] Seeded crash/reorder/torn-write campaigns (`>= 200` seeds across `Route D + Pack`, `Route C + Pack`, `DualRegionContainer`, and `redb ST-005`) record zero `Data-First` violations (`INV-003`), zero lost `fsync`ed data (`INV-010`, `INV-020`), zero GC reachable-object losses (`INV-009`), zero `ReaderPin` violations (`INV-023`), and 100% `ESTALE` enforcement (`INV-029`).
- [x] `prototypes/` workspace continues passing without regression, and Stage 1 verification summary is documented clearly in test output/PR notes.

## Out of Scope

- Cross-protocol FUSE/MCP/HTTP `INV-013` and `Overlay` tests (Stage 2), `work.pfs` `INV-014`/`026`/`031` (Stage 3), and `Full Encryption` `INV-017` / `Sync` `INV-015` / `Merge` `INV-016` (Stage 4).
