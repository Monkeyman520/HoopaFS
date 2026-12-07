# Managed Provider, Isolation, Dual-Track Quota, and Handle Fast Path

**Ticket ID:** T0005
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Deliver `ManagedProvider` (`FS-001`–`FS-011`, sparse/EOF zero-fill, `link()` -> `ENOTSUP`), in-process `Workspace`/`Namespace`/`Capability`/`DualTrackQuota`/`PortabilityProfile` enforcement, `FileLayoutEngine`, and `HandleFastPath` with Vectored IO (`bytes::Bytes`), `L1 ImmutableBlobCache`, and shared `DirtyBuffer`.

## Affected Surfaces

- `crates/fs-core/src/provider/managed.rs` — `FS-001..011`, `FS-012` zero-fill, `FS-009` `ENOTSUP` (`nlink = 1`).
- `crates/fs-core/src/isolation/` — `Workspace`, `Namespace` root/symlink containment (`INV-012`), `Capability` authorization/revocation (`INV-011`), `DualTrackQuota` (`Workspace Logical Quota` + `Exclusive Write Budget`, `SEC-007`), dirty-memory/concurrency bounds (`SEC-009`), and `PortabilityProfile` diagnostics (`INV-018`).
- `crates/fs-core/src/layout/` — `INLINE_THRESHOLD = 1 KiB` (`16 KiB` ceiling), `DEFAULT_CHUNK_SIZE = 1 MiB` (`256 KiB–1 MiB`), extent mapping.
- `crates/fs-core/src/io/` — `Handle` (`VolumeId`, `BranchId`, `BranchEpoch`, `InodeId`, `Generation`, `Capability`), `read_at`/`write_at`/`read_into`, `batch_stat`, `readv`/`writev` (`bytes::Bytes`), `L1 ImmutableBlobCache`, shared `DirtyBuffer` (`INV-013` single-Core).

## Approach

- Enforce `Namespace` containment and `Capability` checks at `open` and on path operations; store validated `Namespace` + `Capability` + `BranchEpoch` inside each `Handle` and re-check `Epoch`, capability revocation, and `DualTrackQuota` on every fast-path IO without repeating path resolution (`INV-021`, [ADR-0005](../../adr/0005-dual-track-quota-and-agent-primitives.md)).
- Use `read_blob_range` + bounded `L1 ImmutableBlobCache` for uncached/cached reads; never load whole multi-MiB blobs for small offset reads ([ADR-0010](../../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md)).
- Expose explicit `DirtyBuffer` discard/invalidation hooks and `epoch` validation on `Handle` for `T0006` `Rollback`.

## Dependencies and Coordination

- **Blocked by:** `T0004` (requires `TxgCoordinator`, `ActiveState`/`DurableState`, and `Data-First` blob allocation).
- **Blocks:** `T0006`, `T0007` (versioning/rollback/AI primitives and GC/`ReaderPin` operate atop open handles, inodes, extents, and dirty buffers).
- **Coordination risks:** Shared ownership of `Handle` and `DirtyBuffer` structs with `T0006`; define clean `BranchEpoch` check + buffer discard methods here.

## Acceptance

- [x] `FS-001`–`FS-011` pass across `ManagedProvider`: create/unlink/rmdir, random read/write, sparse/EOF zero-fill, inode-stable rename/overwrite with cycle rejection, symlinks, `flush`/`fsync`/dir-`fsync`, same-epoch open-unlinked handles (`INV-008`), and explicit `ENOTSUP` on `link()` (`nlink == 1`).
- [x] `Namespace` `../`/symlink escape attempts fail (`INV-012`), revoked/RO handles reject writes (`INV-011`, `INV-021`), `Portable` profile flags case collisions and Windows reserved names without silent overwrite (`INV-018`), and multi-session reads/writes on one Core stay coherent (`INV-013`).
- [x] `DualTrackQuota` enforces `Workspace Logical Quota` (`O(1)` bytes/inodes) and `Exclusive Write Budget` accurately across CoW writes and shared file deletions.
- [x] `HandleFastPath` (`read_at`/`write_at`/`read_into`/`batch_stat`/`readv`/`writev` with `bytes::Bytes`) performs zero per-op path lookups and serves small offset reads via `read_blob_range` + bounded `L1 ImmutableBlobCache`.

## Out of Scope

- Frozen-Lower `Overlay` (`Extent Copy-up`), `Passthrough` (`P1`), `SEC-008` IOPS throttling (`P1`), and Linux FUSE/MCP/HTTP adapters (Stage 2).
