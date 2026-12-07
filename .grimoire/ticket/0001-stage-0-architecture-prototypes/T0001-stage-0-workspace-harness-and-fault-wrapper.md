# Stage 0 Workspace, Shared Seams, Benchmark Harness, and Fault Wrapper

**Ticket ID:** T0001
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Establish the isolated `prototypes/` Cargo workspace and `proto-common` crate providing shared domain types, trait seams, a tiered reproducible benchmark harness (grouped by durability), and a deterministic Fault Injection Wrapper so all Wave 0A and 0B prototypes share identical measurement and failure-injection semantics.

## Affected Surfaces

- `prototypes/Cargo.toml` (workspace root; no Phase 1 `crates/` or business servers)
- `prototypes/proto-common/` (`types`, `seams`, `bench_harness`, `fault_wrapper`)
- Contract boundary: `MetadataEngine`, `FaultInjectingStorage`, `PhysicalAllocator`, `TxgCoordinator`, `HandleFastPath`, `PortableImageReader`, `RemoteSimBackend`

## Approach

- Define clean core IDs (`PoolId`, `VolumeId`, `BranchId`, `BranchEpoch`, `InodeId`, `InodeGen`, `BlobId`, `LocationGen`, `CommitId`, `OperationId`), durability enums (`Volatile`, `Writeback`, `Durable`), and explicit error codes (`ESTALE`, `ENOTSUP`, `ENOSPC`, `ResyncRequired`, `CorruptionDetected`) without leaking `redb`/`SQLite` types.
- Build the benchmark runner supporting `--tier ci-fast` and `--tier decision` plus deterministic `--seed`, recording CPU/RAM/OS, durability mode, exact reproduction command, and emitting structured JSON/CSV + Markdown summary tables.
- Implement `FaultInjectingStorage` wrapping both block/file IO and simulated byte storage with seeded deterministic injection for: un-fsynced write loss on crash, torn/partial writes, write reordering before `fsync`, `ENOSPC` threshold triggers, and silent bit-flips, tracking injected events via `FaultReceipt`.

## Dependencies and Coordination

- **Blocked by:** None.
- **Blocks:** `T0002`, `T0003`, `T0004`, `T0005`, `T0008`, `T0009` (all consume `proto-common` seams, harness, or fault wrapper).
- **Coordination risks:** Changing trait signatures later impacts Wave 0A/0B crates; lock minimal trait interfaces carefully and verify with mock implementations in `proto-common` tests.

## Acceptance

- [ ] `cargo test -p proto-common` passes on Windows (`rustc 1.96.1`), including unit tests proving every fault mode (power-loss drop, torn write, reorder, `ENOSPC`, bit-flip) triggers deterministically under a fixed seed.
- [ ] `proto-common` benchmark harness executes a minimal smoke run in `--tier ci-fast` and `--tier decision` modes, writing valid JSON + Markdown output containing durability tag, seed, hardware info, and CLI command.
- [ ] Zero `redb`, `SQLite`, `Axum`, `rmcp`, or `fuser` types appear in `proto-common` public trait signatures ([ADR-0001](../../adr/0001-core-architecture-and-module-boundaries.md)).

## Out of Scope

- Concrete metadata engine implementations (`T0002`), TXG scheduler (`T0003`), or Pack/Directory storage (`T0004`).
- Production `fs-core` crate layout or CLI/HTTP/MCP shells.
