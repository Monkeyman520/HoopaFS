# `.pfs` v1 Format, `64 KiB` BLAKE3 Merkle Codec, and Core Enumeration Seams

**Ticket ID:** T0001
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Establish the `crates/fs-image` workspace crate with the unified scope-tagged `.pfs` v1 binary format, `64 KiB` BLAKE3 Merkle tree with $O(\log N)$ inclusion proofs, fail-closed adversarial validation (`INV-026`, `INV-031`), and minimal additive read-only enumeration methods on `fs-core::MetadataStore` (`list_volumes`, `list_commits`, `list_sync_anchors`).

## Affected Surfaces

- `Cargo.toml` — register `crates/fs-image` in workspace members and export `fs-image` path dependency.
- `crates/fs-core/src/traits.rs` & `crates/fs-core/src/format.rs` — add `list_volumes(&self) -> FsResult<Vec<VolumeId>>`, `list_commits(&self, volume: VolumeId) -> FsResult<Vec<CommitNode>>`, and `list_sync_anchors(&self, volume: VolumeId) -> FsResult<Vec<SyncAnchor>>` on `MetadataStore`; add `.pfs` magic/feature constants if aligned with `FMT-001`. Preserve zero dependency from `fs-core` on `fs-image` or `fs-storage`.
- `crates/fs-storage/src/metadata/{memory,route_c,route_d}.rs` & `crates/fs-storage/src/live_image/{dual_region,redb_single}.rs` — implement `list_volumes`, `list_commits`, and `list_sync_anchors`.
- `crates/fs-image/Cargo.toml`, `crates/fs-image/src/{lib,format,merkle}.rs` — `.pfs` v1 header/manifest/metadata/data/Merkle/footer structures, canonical deterministic serialization, `64 KiB` Merkle tree builder and $O(\log N)$ block proof verifier, and strict bounds/feature/path-escape validation.

## Approach

- Reuse and graduate the proven Stage 0 `prototypes/proto-image/src/{format,merkle}.rs` design into `crates/fs-image`, upgrading the manifest/metadata schema to carry `ImageScope` (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`), canonical POSIX attributes, symlinks, extent mappings, and optional `Volume`/`Pool` `BranchMeta`, `SnapshotMeta`, `CommitNode` DAG, and `SyncAnchor` tables.
- Reserve P1 `incompat_features` / `ro_compat_features` flags (`compression`, `encryption`, `incremental`) and a crypto bootstrap slot in the v1 header; reject any unknown `incompat_features` bitmask, unsupported `format_version`, header `CRC32C` mismatch, truncated file, section overlap/length bomb, footer mismatch, or `../`/absolute/NUL path entry with `IncompatibleFormat` or `CorruptionDetected`.
- Implement `list_volumes`, `list_commits`, and `list_sync_anchors` cleanly across all `fs-storage` metadata stores and verify parity in unit tests.

## Dependencies and Coordination

- **Blocked by:** none.
- **Blocks:** `T0002`, `T0003`, `T0004`, `T0005` (all consume `crates/fs-image` crate layout, `.pfs` format/Merkle types, and `MetadataStore` enumeration).
- **Coordination risks:** Touches root `Cargo.toml` and `crates/fs-core/src/traits.rs`; complete before parallel `T0002`/`T0004`/`T0005` work begins.

## Acceptance

- [x] `crates/fs-image` compiles cleanly in the Cargo workspace, and `fs-core` retains zero dependencies on `fs-image` or `fs-storage` (`ADR-0001`).
- [x] All five `fs-storage` `MetadataStore` implementations (`Memory`, `RouteD`, `RouteC`, `DualRegion`, `RedbSingleFile`) return accurate `list_volumes`, `list_commits`, and `list_sync_anchors` results.
- [x] `MerkleTree` builds and verifies `64 KiB` block proofs in $O(\log N)$ and detects any 1-byte modification in data blocks, tree nodes, header, or footer (`INV-031`).
- [x] Adversarial `.pfs` inputs (unknown `incompat_features`, bad CRC32C, truncated footer/data, length bombs, overlapping offsets, `../` or absolute paths) are rejected fail-closed (`INV-026`).

## Out of Scope

- Segment compression (`IMG-011`), encryption (`IMG-012`), and incremental delta encoding (`IMG-013`) beyond reserving header feature bits.
