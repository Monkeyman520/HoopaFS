# TXG Durability Engine, Three-State Model, and Idempotent Commits

**Ticket ID:** T0004
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Implement the `fs-core` transaction & durability engine (`ActiveState` / `DurableState` / `PublishedState` separation, `TransactionGroup` + Group Commit + `fsync` barrier, `Data-First` vs `Shared Transaction Domain` orchestration, fine-grained optimistic conflict validation, and `Unknown` `OperationId` idempotency).

## Affected Surfaces

- `crates/fs-core/src/transaction/` (`txg.rs`, `mutation_plan.rs`, `idempotency.rs`, `mod.rs`).
- `crates/fs-core/src/state/` (`ActiveState`, `DurableState`, `PublishedState` revision tracking per `Branch`).

## Approach

- Implement `TransactionGroup` lifecycle (`Open -> Quiescing -> Syncing -> Committed / Failed -> Retired`) with single Pool writer commit executor + bounded Group Commit batching (ops/bytes/time thresholds) ([ADR-0008](../../adr/0008-freeze-tiered-metadata-engine.md)).
- Implement `Data-First, Metadata-Second` for decoupled stores (`Pack`, `LocalDir`, `DualRegion` blob appends): register `BlobId` as `Staged` -> write & sync blob data + dir entries -> atomically commit metadata (`INV-003`). Support `Shared Transaction Domain` single-tx commit when backend `Capability` declares it (`redb` `ST-005`).
- Enforce `MutationPlan` bounded read-set/predicate checks (dentry non-existence, empty-dir `rmdir`, rename ancestor cycle) without spurious `Branch HEAD` conflicts (`INV-004`).
- Distinguish `Committed`, `Aborted`, `Conflict`, and `Unknown`; verify `OperationId` + payload digest in idempotency lookup so retrying `Unknown` never duplicates non-idempotent operations and mismatched digests are rejected (`INV-024`, [ADR-0003](../../adr/0003-three-state-model-txg-and-data-first-durability.md)).

## Dependencies and Coordination

- **Blocked by:** `T0002`, `T0003` (requires concrete `MetadataStore` and `BlobStore` / `LiveImage` implementations).
- **Blocks:** `T0005` (`ManagedProvider` and `HandleFastPath` flush/commit through `TxgCoordinator`).
- **Coordination risks:** Ensure `ActiveState` and `DurableState` interfaces cleanly expose branch revision numbers and dirty extent flush hooks for `T0005` and `T0006`.

## Acceptance

- [x] Concurrent non-conflicting `MutationPlan`s batch-commit via Group Commit without spurious `HEAD` conflicts, while true structural conflicts (`rmdir` non-empty, `rename` cycle, duplicate create) abort atomically (`INV-004`).
- [x] `fsync` barrier blocks until all prior accepted branch writes and dependencies (`Data-First` blobs + metadata) reach `DurableState` (`INV-010`, `INV-020`), and `FaultInjectingDevice` crash before metadata commit produces zero dangling extent pointers (`INV-003`).
- [x] Simulated `Unknown` commit outcome resolves via `OperationId` status lookup without duplicate mutation, and reusing an `OperationId` with a different payload digest is rejected (`INV-024`).
- [x] Requesting durable commit on a `Memory` pool without explicit volatile profile fails upfront (`INV-025`).

## Out of Scope

- Multi-node distributed consensus, Raft logs, or cross-pool distributed transactions (`CONSTITUTION` Art. 5 §2).
