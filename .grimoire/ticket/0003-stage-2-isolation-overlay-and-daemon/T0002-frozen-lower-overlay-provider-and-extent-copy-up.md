# Frozen-Lower Overlay Provider, Dual Lower Backends, and Extent Copy-Up

**Ticket ID:** T0002
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Deliver the P0 `FrozenLowerOverlay` architecture: backend-agnostic `FrozenLower` trait in `fs-core`, `SnapshotLower` (`fs-core`) and `HostDirFrozenLower` (`fs-storage`), and `OverlayProvider` implementing `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, core `Extent Copy-up`, `Full Copy-up` fallback, and `Stable Overlay Inode` identity while sharing `HoopaCore`'s `DirtyBufferManager`, `L1ImmutableBlobCache`, `HandleFastPath`, and `BranchEpoch` `ESTALE` contract.

## Affected Surfaces

- `crates/fs-core/src/provider/lower.rs` (new) — `FrozenLower` trait, `LowerOrigin` (`SnapshotCommit` / `HostDirDigest` / future `PortableImage`), `LowerNodeMeta`, and byte-range read contract.
- `crates/fs-core/src/types.rs` / `crates/fs-core/src/layout.rs` — extent representation supporting upper blob extents and read-only lower byte-range references (or overlay extent mapping) for `Extent Copy-up`.
- `crates/fs-core/src/provider/overlay.rs` (new) & `crates/fs-core/src/provider/mod.rs` — `OverlayProvider` implementing `FilesystemProvider`.
- `crates/fs-core/src/io/handle.rs` — handle/layout read assembly across upper dirty buffers, upper extents, and frozen lower ranges, keeping `InodeId`/`Generation` stable across copy-up and enforcing `BranchEpoch` `ESTALE`.
- `crates/fs-storage/src/lower/host_dir.rs` (new) & `crates/fs-storage/src/lib.rs` — `HostDirFrozenLower` read-only host directory lower with origin digest/fingerprint and root-containment safety.

## Approach

- Define `FrozenLower` in `fs-core` with zero dependencies on OS-specific or DB crates (`ADR-0001`): `origin()`, `stat(lower_ino)`, `lookup(parent_ino, name)`, `readdir(...)`, `read_range(lower_ino, offset, len)`, and `readlink(lower_ino)`.
- Implement `SnapshotLower` directly over `MetadataStore::get_inode_at_commit` / `lookup_dentry_at_commit` + `BlobStore::read_blob_range` + `L1ImmutableBlobCache` (`ReaderPin`-safe).
- Implement `HostDirFrozenLower` in `fs-storage` by indexing/snapshotting immutable host directory entries and file metadata at attach time (computing an origin fingerprint/digest and rejecting symlink escapes outside the lower directory root; external live host mutations remain unsupported in P0).
- Implement `OverlayProvider` storing upper state in a dedicated upper `Branch` inside `MetadataStore`:
  - Persist explicit whiteout and opaque-directory markers in upper metadata so deleted lower entries stay hidden and recreated directories do not leak old lower children.
  - Maintain a deterministic stable overlay `InodeId` mapping across lower-only reads, `Metadata Copy-up`, `Extent Copy-up`, and `Full Copy-up` so open handles remain valid within the same `BranchEpoch` (`INV-008`).
  - On `setattr`/`chmod`/`chown`, perform `Metadata Copy-up` (upper metadata record referencing lower content) without copying file payload blobs.
  - On partial write or truncate of a lower file, perform **`Extent Copy-up`** by copying only modified ranges/extents to upper storage (`DirtyBufferManager` -> `Data-First` `Blob` allocation charged to `Exclusive Write Budget`), preserving read-only lower range references for unmodified regions; provide `Full Copy-up` as explicit fallback when lower ranges cannot be shared safely.
  - Ensure `apply_batch` (`INV-030`) and `Rollback` (`INV-029` `ESTALE`) operate cleanly over `OverlayProvider`.

## Dependencies and Coordination

- **Blocked by:** `T0001` (requires `FilesystemProvider` trait and hardened `Namespace`/`HandleFastPath`/`DualTrackQuota`).
- **Blocks:** `T0004` (`WorkspaceRegistry` supports `OverlayProvider`), `T0006` (FUSE exposes overlay workspaces).
- **Coordination risks:** Touches `crates/fs-core/src/layout.rs`, `io/handle.rs`, and `types.rs`; ensure `ManagedProvider` tests stay 100% intact.

## Acceptance

- [x] Both `SnapshotLower` and `HostDirFrozenLower` satisfy `FrozenLower` contract tests (`lookup`, `stat`, `readdir`, `read_range`, `readlink`, `LowerOrigin`).
- [x] `OverlayProvider` passes unit and integration tests for `Whiteout`, `Opaque Directory`, `Metadata Copy-up` (zero data blob writes), `Extent Copy-up` (4 KiB overwrite on multi-MiB lower file writes only delta extent while reading untouched ranges accurately), `Full Copy-up` fallback, and `Stable Overlay Inode` identity across copy-up.
- [x] `DualTrackQuota` charges only newly allocated upper bytes to `Exclusive Write Budget` while maintaining `O(1)` `Workspace Logical Quota` across overlay creates/whiteouts/copy-ups.
- [x] `OverlayProvider` respects `BranchEpoch` `Rollback` (`ESTALE`, `INV-029`) and atomic `apply_batch` (`INV-030`), and `fs-core` retains zero dependencies on storage/protocol crates.

## Out of Scope

- `PortableImage` (`work.pfs`) `FrozenLower` implementation (Stage 3) and mutable/live lower or `Passthrough` (`openat2`) (Stage 2.5 / P1).
