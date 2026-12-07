# Data Backends: Memory, Pack Segment, LocalDir, and Live Images

**Ticket ID:** T0003
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Implement Stage 1 `BlobStore` and `LiveImage` (`work.img`) backends in `fs-storage` with frozen Stage 0 layout thresholds and `FMT-001` headers: `MemoryBlobStore`, `PackSegmentStore` (`ST-011`), `LocalDirBlobStore` (`ST-004` debug), `DualRegionContainer` (default `work.img`), and `redb` single-file (`ST-005`).

## Affected Surfaces

- `crates/fs-storage/src/blob/` (`memory.rs`, `pack.rs`, `local_dir.rs`, `mod.rs`).
- `crates/fs-storage/src/live_image/` (`dual_region.rs`, `redb_single.rs`, `mod.rs`).

## Approach

- **`PackSegmentStore` (`ST-011`, [ADR-0009](../../adr/0009-freeze-pack-live-image-and-layout-thresholds.md)):** Append-only immutable segments defaulting to `PACK_SEGMENT_SIZE = 64 MiB` (configurable `16–256 MiB`), `FMT-001` segment header, cached read-only segment file handles, and `read_blob_range(location, offset, len)` avoiding whole-blob reads ([ADR-0010](../../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md)).
- **`LocalDirBlobStore` (`ST-004`):** Debug/reference one-file-per-blob store with explicit directory `fsync` on publish.
- **`DualRegionContainer` (`work.img` primary, [ADR-0009](../../adr/0009-freeze-pack-live-image-and-layout-thresholds.md)):** Single-file RW container with double-buffered `CRC32C`-verified Region A superblock/metadata index (`FMT-001` header) + Region B sequential append-only blob region.
- **`redb` Single-File (`ST-005`):** Shared-transaction-domain single-file backend enforcing `INLINE_THRESHOLD = 1 KiB` default and **`16 KiB` hard ceiling** (rejecting configs `> 16 KiB` upfront).

## Dependencies and Coordination

- **Blocked by:** `T0001` (requires `BlobStore` trait, `PoolLock`, `DurabilityDevice`, and `FMT-001` headers).
- **Blocks:** `T0004` (`TxgCoordinator` coordinates `Data-First` and `Shared Transaction Domain` durability across these stores).
- **Coordination risks:** Runs in parallel with `T0002`; confine edits to `crates/fs-storage/src/blob/` and `crates/fs-storage/src/live_image/`.

## Acceptance

- [x] Shared `BlobStore` conformance suite passes on `Memory`, `PackSegmentStore`, `LocalDirBlobStore`, `DualRegionContainer`, and `redb` `ST-005` (write, `read_blob_range`, `sync`, `delete`, reopen).
- [x] `redb` `ST-005` rejects any configuration requesting `inline_threshold > 16 KiB` upfront and defaults to `1 KiB`.
- [x] `DualRegionContainer` survives interrupted superblock update via double-buffered Region A ping-pong headers (`CRC32C` validated) and rejects unknown `FMT-001` `incompat_features`.
- [x] `PackSegmentStore` exposes segment geometry (`16–256 MiB`, `64 MiB` default) and supports `read_blob_range` without reading entire multi-MiB blobs.

## Out of Scope

- Pack segment compaction & `ReaderPin` reclamation (`T0007`) and `work.pfs` `PortableImage` (Stage 3).
