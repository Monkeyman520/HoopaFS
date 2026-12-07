# Prototype F: Fault Injection Recovery, 5-State Hybrid GC, and Epoch Rollback

**Ticket ID:** T0005
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Verify crash safety, 5-state Hybrid GC correctness, `ReaderPin`-protected Pack Compaction, `ENOSPC` reserve forward progress, and Rollback `BranchEpoch` `ESTALE` revocation under deterministic seeded fault injection.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-recovery`)
- `prototypes/proto-recovery/` (`gc_state_machine`, `compaction_pin`, `reserves`, `epoch_rollback`, `fault_campaigns`)

## Approach

- Execute deterministic seeded fault campaigns via `FaultInjectingStorage` (`T0001`) against `Pack/Segment` and single-file containers (`T0004`): power-loss un-fsynced drop, torn writes, write reordering, `ENOSPC` at `90% / 95% / 99% / 100%`, and silent block bit-flips.
- Enforce `Data-First, Metadata-Second` recovery (`INV-003`, `INV-010`, `INV-020`), verifying orphan `Staged` blobs are cleaned while committed metadata never points to missing or unverified data, and silent corruptions are detected via checksums.
- Implement and stress-test the 5-state `Blob` machine (`Staged -> Published -> Retired -> Reclaimable -> Deleted`) with mutually exclusive `Retired -> Reclaimable` vs reference acquisition and no resurrection (`INV-009`, `INV-022`), plus Pack Compaction verifying `LocationGeneration` switch only after new-copy checksum verification and holding old segment space until all `ReaderPin`s drop (`INV-023`).
- Verify Pool Physical Reserves (`Metadata`, `Maintenance`, `Emergency`) enable delete/GC/compaction/recovery under `ENOSPC` (`INV-028`), and verify `Branch` `Rollback` increments `BranchEpoch`, drops dirty buffers, fires invalidation hooks, returns `ESTALE` on stale handles (`INV-029`), and preserves same-epoch open-unlinked handles (`INV-008`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`FaultInjectingStorage`), `T0004` (`Pack/Segment` and `LocationGeneration` storage layout).
- **Blocks:** `T0007` (Prototype E enforces `BranchEpoch` `ESTALE` and invalidation hooks), `T0010` (Freeze Gate).
- **Coordination risks:** Seeded fault failures must remain deterministic and reproducible via logged CLI seed for debugging and `T0010` report attribution.

## Acceptance

- [ ] Seeded fault campaigns (power-loss drop, torn write, reorder, `ENOSPC`, bit-flip) pass `INV-003`, `INV-010`, and `INV-020` across repeated crash-and-recover iterations with zero dangling metadata pointers.
- [ ] Concurrent GC + reference-acquisition + Compaction stress tests prove zero reachable blob deletion (`INV-009`), zero `Reclaimable` resurrection (`INV-022`), and zero old-segment reuse while any `ReaderPin` is held (`INV-023`).
- [ ] Under user-data `ENOSPC`, deleting files, running GC/compaction, and crash recovery succeed using `Metadata`/`Maintenance`/`Emergency` reserves (`INV-028`).
- [ ] `Rollback` tests prove prior-epoch open handles return `ESTALE` on read/write/flush (`INV-029`) while unlinked open handles within the same `BranchEpoch` continue reading/writing (`INV-008`).

## Out of Scope

- Full-encryption crash recovery (`INV-017` P1/Phase 4) and distributed multi-node fencing (`T0009`).
