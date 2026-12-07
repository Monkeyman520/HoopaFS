# Workspace, Core Contracts, Profiles, and Format Headers

**Ticket ID:** T0001
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Establish the root Cargo workspace (`fs-core`, `fs-storage`, `fs-cli`, excluding `prototypes`), core domain types and error taxonomy, `FilesystemProfile` (`CFG-001`), `FMT-001` format headers/feature masks, stable `fs-core` trait seams, exclusive `PoolLock`, and deterministic `FaultInjectingDevice`.

## Affected Surfaces

- Root `Cargo.toml` (`members = ["crates/fs-core", "crates/fs-storage", "crates/fs-cli"]`, `exclude = ["prototypes"]`).
- `crates/fs-core/` — Domain IDs (`PoolId`, `VolumeId`, `BranchId`, `BranchEpoch`, `WorkspaceId`, `SessionId`, `InodeId`, `Generation`, `ContentRevision`, `BlobId`, `LocationGeneration`, `CommitId`, `SnapshotId`, `CheckpointId`, `OperationId`, `LogicalLineageId`), `FsError` (incl. `StaleEpoch`/`ESTALE`, `NotSupported`/`ENOTSUP`, `NoSpace`/`ENOSPC`, `CapabilityUnsupported`, `IncompatibleFormat`, `ResyncRequired`), `Capability`, `FilesystemProfile` (`CFG-001`), `FormatHeader` (`FMT-001`), and trait seams (`MetadataStore`, `BlobStore`, `DurabilityDevice`, `FilesystemProvider`, `MaintenanceEngine`).
- `crates/fs-storage/` — Skeleton module split (`src/metadata/`, `src/blob/`, `src/live_image/`), OS exclusive `PoolLock`, and `FaultInjectingDevice` test wrapper.
- `crates/fs-cli/` — Minimal crate skeleton.

## Approach

- Keep `fs-core` strictly free of `redb`, `SQLite`, `OpenDAL`, `Axum`, `rmcp`, `fuser`, and `Tokio` ([ADR-0001](../../adr/0001-core-architecture-and-module-boundaries.md)).
- Implement `FormatHeader` serialization/validation with `magic`, `format_version`, `compat_features`, `incompat_features`, and `ro_compat_features`, rejecting any unknown `incompat_features` bit (`INV-025`, [ADR-0012](../../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md)).
- Validate `FilesystemProfile` (`EphemeralAgent`, `PortableWorkspace`, `DurableStorage`, `HighThroughputData`, `RemoteWorkspace`, `SecureWorkspace`) against backend `Capability` upfront so durable requirements on volatile backends fail explicitly (`INV-025`).

## Dependencies and Coordination

- **Blocked by:** None.
- **Blocks:** `T0002`, `T0003` (both implement the trait seams, `FMT-001` headers, `PoolLock`, and `DurabilityDevice` contracts established here).
- **Coordination risks:** Trait changes later ripple into `T0002`–`T0008`; pre-declare `fs-storage` sub-module boundaries (`metadata`, `blob`, `live_image`) cleanly so `T0002` and `T0003` execute in parallel without merge conflicts.

## Acceptance

- [x] `cargo check --workspace` passes with `fs-core` having zero direct dependencies on `redb`, `rusqlite`, `tokio`, `axum`, `rmcp`, or `fuser` (verified by a `cargo metadata` / dependency test).
- [x] `prototypes/` continues to compile and pass untouched (`exclude = ["prototypes"]`).
- [x] Unit tests prove `FMT-001` rejects unknown `incompat_features` and mismatched `magic`/`format_version`, and `CFG-001` rejects durable profiles atop volatile capabilities (`INV-025`).
- [x] Unit tests prove `PoolLock` blocks a second concurrent open on the same persistent path and `FaultInjectingDevice` deterministically injects crash drop, torn write, reorder, `ENOSPC`, and bit-flips under a fixed seed.

## Out of Scope

- Concrete `Memory` / `Route D` / `Route C` metadata engines (`T0002`) and concrete `Pack` / `DualRegion` / `redb` data backends (`T0003`).
