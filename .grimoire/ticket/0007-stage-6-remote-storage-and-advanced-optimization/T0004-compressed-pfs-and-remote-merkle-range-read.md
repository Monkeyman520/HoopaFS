# Compressed `.pfs` (`IMG-011`) and Remote Merkle Range Read (`IMG-014`, `IMG-017`)

**Ticket ID:** T0004
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 3), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Extend `crates/fs-image` to support per-`64 KiB`-block `LZ4`/`Zstd` compression (`FEATURE_P1_COMPRESSED`, `IMG-011`) and remote on-demand Range Read lazy mounting (`IMG-014`, `IMG-017`) via `PfsByteSource` (`LocalFileSource`, `HttpRangeSource`, `OpenDalRangeSource`) while preserving $O(\log N)$ BLAKE3 Merkle verification (`INV-026`, `INV-031`), `Compress-then-Encrypt`, and `FrozenLowerOverlay` composability.

## Affected Surfaces

- `crates/fs-image/Cargo.toml`: Add `lz4_flex`, `zstd`, and `opendal`/HTTP range client support (keeping `fs-core` untouched).
- `crates/fs-image/src/format.rs`, `export.rs`, `restore.rs`, `crypto.rs`: Activate `FEATURE_P1_COMPRESSED = 1 << 1` in `KNOWN_INCOMPAT_FEATURES`, encode per-block compression metadata in `.pfs` index entries, execute `Compress-then-Encrypt` when combined with `FEATURE_P1_ENCRYPTED`, skip incompressible blocks automatically, and preserve backward compatibility with uncompressed Stage 3–5 `.pfs` images.
- `crates/fs-image/src/source.rs` & `lazy_mount.rs`: Introduce `PfsByteSource` (`read_exact_at(offset, len)`) with `LocalFileSource`, `HttpRangeSource` (HTTP `Range` requests), and `OpenDalRangeSource`, optional persistent local verified-block disk cache alongside the bounded memory LRU, and refactor `PortableImageLower` onto `PfsByteSource`.

## Approach

- Keep `MerkleTree` leaf verification anchored to `64 KiB` (or ciphertext-stride) stored blocks so `PortableImageLower` verifies each fetched block in $O(\log N)$ prior to decompression/decryption and caching (`INV-026`, `INV-031`).
- Ensure mounting a remote `.pfs` fetches only header, footer, manifest, metadata, and Merkle tree (`data_bytes_read == 0`), pulling bulk data blocks strictly on demand when files are read or overlay-copied-up.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`CompressionAlgorithm` / `BackendCapabilities`), `T0002` (`OpenDalBlobStore` / mock S3 & OpenDAL range fixtures).
- **Blocks:** `T0008` (daemon/CLI remote `.pfs` mounting and compressed export).
- **Coordination risks:** Coordinate `FEATURE_P1_COMPRESSED` block flags cleanly so uncompressed Stage 3–5 `.pfs` tests continue passing unchanged.

## Acceptance

- [ ] Exporting and restoring `.pfs` with `LZ4` and `Zstd` (plain and `Compress-then-Encrypt`) preserves `INV-014` byte-for-byte identity and skips incompressible blocks automatically; Stage 3–5 uncompressed `.pfs` images continue to mount and restore cleanly.
- [ ] Lazy mounting a remote `.pfs` over `HttpRangeSource` and `OpenDalRangeSource` performs zero bulk data reads at mount time (`data_bytes_read == 0`), reads single files via bounded Range requests, and works under `FrozenLowerOverlay` CoW writes.
- [ ] Flipping 1 byte in any remote compressed/encrypted block is caught in $O(\log N)$ by BLAKE3 Merkle verification (`INV-026`, `INV-031`).

## Out of Scope

- Incremental `.pfs` diff containers (`FEATURE_P1_INCREMENTAL`) unless explicitly required later.
