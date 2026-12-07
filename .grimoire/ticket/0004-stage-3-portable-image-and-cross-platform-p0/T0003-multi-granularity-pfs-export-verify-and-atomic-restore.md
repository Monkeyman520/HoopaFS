# Multi-Granularity `.pfs` Export, Verify, and Atomic Cross-Backend/Host Restore

**Ticket ID:** T0003
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Deliver unified scope-tagged `.pfs` export (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`), full image verification (`IMG-010`), and atomic lossless restoration (`IMG-003`, `INV-014`) into any `StoragePool` backend or host OS directory.

## Affected Surfaces

- `crates/fs-image/src/export.rs` — scope-tagged exporters (`export_snapshot`, `export_branch`, `export_volume`, `export_pool`, `export_workspace`, `export_directory`) writing deduplicated data segments, `64 KiB` BLAKE3 Merkle tree, canonical POSIX metadata, and `GitWorkspaceDiagnostics` into temp `.pfs` + `sync_all()` + atomic rename.
- `crates/fs-image/src/restore.rs` — full verifier (`verify_image`, `inspect_image`) and atomic restorers (`restore_to_pool`, `restore_to_directory`) with view selection for multi-tree images and zero partial state on error.
- `crates/fs-image/src/lib.rs` — expose high-level export, verify, inspect, and restore APIs.

## Approach

- Deduplicate immutable data payloads within `.pfs` data segments (content-addressed offset/length table keyed by BLAKE3 hash during export) so multi-branch `Volume` and `Pool` exports avoid duplicating shared CoW blocks while preserving logical `Extent` mappings and `Commit` DAG lineage (`LogicalLineageId`, `BranchMeta`, `SnapshotMeta`, `SyncAnchor`).
- Support `Workspace` export through `FilesystemProvider` / `OverlayProvider` (capturing materialized logical view respecting `Namespace` root containment `INV-012`, `Whiteout`, `OpaqueDir`, and `Extent Copy-up` merged content) as well as `ManagedProvider`.
- On `restore_to_pool`, validate the entire `.pfs` Merkle tree and `PortabilityProfile` before importing into the target `HoopaCore`, reconstructing files, permissions/exec bit, timestamps, symlinks, and (for `Volume`/`Pool`) `Branch`es, `Snapshot`s, `Commit`s, and `SyncAnchor`s atomically via TXG/durable sync; verify `restore_to_directory` against target host `PortabilityProfile` and stage into a temporary directory before swap/commit so failed restores leave zero partial files (`INV-014`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`.pfs` v1 codec/Merkle + `MetadataStore` enumeration), `T0002` (`PortabilityProfile` + `GitWorkspaceDiagnostics`).
- **Blocks:** `T0006` (`fs-cli` `image` subcommands).
- **Coordination risks:** Coordinate `crates/fs-image/src/lib.rs` exports with `T0004` and `T0005`.

## Acceptance

- [x] All six scopes (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`) export cleanly to `.pfs` v1 with reproducible canonical ordering and deduplicated shared data segments.
- [x] `Volume` and `Pool` `.pfs` exports restore into any P0 `StoragePool` backend (`Memory`, `Pack`, `LocalDir`, `DualRegion`, `RedbSingleFile`) preserving file contents, POSIX mode/exec bit, symlinks, `Branch`es, `Snapshot`s, `Commit` DAG (`LogicalLineageId`), and `SyncAnchor`s byte-for-byte (`INV-014`).
- [x] `Snapshot`, `Branch`, `Workspace`, `Directory`, and selected `(volume, branch/snapshot)` views restore cleanly to host OS directories when compatible, and fail closed with zero partial state on `PortabilityProfile` violation or simulated mid-restore failure (`INV-014`, `INV-018`).
- [x] `verify_image` detects any corrupted data block, Merkle node, header, or footer (`INV-026`, `INV-031`).

## Out of Scope

- Incremental `.pfs` deltas (`IMG-013`) and compression/encryption (`IMG-011`, `IMG-012`).
