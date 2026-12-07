# Read-Only `Lazy Mount` (`FrozenLower`) and `PortableImage + Writable Overlay`

**Ticket ID:** T0004
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Implement `PortableImageLower` in `crates/fs-image` satisfying `fs-core::FrozenLower` with $O(\log N)$ on-demand `64 KiB` BLAKE3 Merkle verification (`IMG-004`, `IMG-016`, `INV-026`, `INV-031`), and compose it seamlessly with `OverlayProvider` for `PortableImage + Writable Overlay` (`IMG-005`).

## Affected Surfaces

- `crates/fs-image/src/lazy_mount.rs` — `PortableImageLower` (implementing `fs_core::FrozenLower` with `LowerOrigin::PortableImage { image_digest }`), `ImageViewSelector` (`Volume`/`Branch`/`Snapshot`/`Commit` or default deterministic view), bounded verified-block LRU/capacity cache, read telemetry counter (verifying zero unread data reads on cold mount), and optional read-only `PortableImageProvider` helper if needed for read-only `.pfs` mounts.
- `crates/fs-image/src/lib.rs` — export `PortableImageLower` and `ImageViewSelector`.

## Approach

- Graduate and harden `prototypes/proto-image/src/lazy_mount.rs`: at open time, read and validate ONLY Header, Manifest, Logical Metadata, Merkle Tree, and Footer (`bytes_read_ratio == 0` for data segments at mount time), compute `image_digest` from the verified header/Merkle root, and resolve the requested view (`ImageViewSelector`) deterministically (rejecting ambiguous multi-volume/multi-branch images when no selector is provided).
- Map logical `.pfs` tree entries to stable deterministic `InodeId`s (`ROOT_INODE_ID = 1` for the selected root) and implement `FrozenLower::{origin, root_inode, stat, lookup, readdir, read_range}`.
- On `read_range(lower_ino, offset, len)`, translate file byte offsets via the `.pfs` extent map into `64 KiB` Merkle block indices, check the bounded verified-block cache, fetch only the required blocks on cache miss, verify each block's $O(\log N)$ Merkle inclusion proof against `root_hash`, and return `FsError::CorruptionDetected` on any mismatch (`INV-026`, `INV-031`).
- Verify `HoopaCore::open_overlay_provider` + `OverlayProvider` layers directly over `Arc<PortableImageLower>` supporting `Extent Copy-up`, `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, `Stable Overlay Inode`, `DualTrackQuota`, `apply_batch` (`INV-030`), and `BranchEpoch` `ESTALE` rollback (`INV-029`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (needs `.pfs` v1 format, Random Access Index, and `64 KiB` Merkle verifier).
- **Blocks:** `T0006` (`fs-cli mount` and `fs-server` `WorkspaceRegistry` `.pfs` integration).
- **Coordination risks:** Isolated to `crates/fs-image/src/lazy_mount.rs`; coordinate `lib.rs` re-exports with `T0003`/`T0005`.

## Acceptance

- [x] Cold `PortableImageLower::open` reads only Header/Manifest/Metadata/Merkle/Footer (`0` bytes read from unread data segments) and rejects invalid/malformed images fail-closed (`INV-026`).
- [x] Multi-tree (`Volume`/`Pool`) images mount cleanly with explicit `ImageViewSelector` and reject ambiguous mounts without selector.
- [x] Random-offset `read_range` verifies touched `64 KiB` blocks in $O(\log N)$ and detects any 1-byte block tampering on first read (`INV-031`), while bounded cache prevents unbounded memory growth.
- [x] `OverlayProvider` over `PortableImageLower` passes `Extent Copy-up`, `Whiteout`, `OpaqueDir`, `Metadata Copy-up`, `apply_batch` (`INV-030`), and `BranchEpoch` `ESTALE` rollback (`INV-029`) without duplicating untouched `.pfs` bytes.

## Out of Scope

- Remote HTTP/S3 Range Read lazy fetching (`IMG-014`, P1).
