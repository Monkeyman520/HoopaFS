# Sparse File (`FS-012`), Xattr (`FS-013`), and Advisory Lock (`FS-014`) in `Managed` & `Overlay`

**Ticket ID:** T0003
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Implement bounded POSIX extensions `FS-012` (Sparse File `punch_hole`/`fallocate`, `SEEK_DATA`/`SEEK_HOLE`, non-hole `blocks` & exclusive write budget), `FS-013` (bounded Xattr CRUD + `Overlay` copy-up + `system.posix_acl_*` storage), and `FS-014` (`AdvisoryLockManager` enforcement + `BranchEpoch` release) across `ManagedProvider` and `OverlayProvider`.

## Affected Surfaces

- `crates/fs-core/src/layout.rs` — add hole-punching extent splitting/trimming over `inline_data`, upper `extents`, and `lower_extents` (plus `Overlay` hole-masking), `lseek_hole(SEEK_DATA | SEEK_HOLE)` extent traversal, and accurate non-hole allocated `blocks` calculation.
- `crates/fs-core/src/provider/managed.rs` — implement `punch_hole` / `fallocate`, `lseek_hole`, `getxattr` / `setxattr` / `listxattr` / `removexattr` (enforcing `XattrLimits` & `XATTR_CREATE`/`XATTR_REPLACE`), `flock`, and `posix_lock`; update `Exclusive Write Budget` when punching holes frees upper extents/blobs on TXG commit.
- `crates/fs-core/src/provider/overlay.rs` — implement sparse `punch_hole` (promoting lower file via `Extent Copy-up` and masking punched range without duplicating untouched lower bytes), `lseek_hole` across merged upper/lower extents, xattr read-through from `FrozenLower` + copy-up on first upper `setxattr`/`removexattr`, and `AdvisoryLockManager` calls.
- `crates/fs-core/src/provider/lower.rs` & `crates/fs-storage/src/lower/host_dir.rs` — extend `FrozenLower` with optional `getxattr`/`listxattr` and `lseek_hole` support for `SnapshotLower` and `HostDirFrozenLower`.

## Approach

- Treat punched ranges in `FileLayoutEngine` by removing or splitting covered `ExtentEntry` / `LowerExtentRef` spans without altering `InodeMeta.size`, zeroing covered `inline_data` slices (or converting to sparse extents if beneficial), and retiring blobs no longer referenced by any remaining extent.
- Validate xattr keys (`!is_empty`, no NUL, length `<= max_key_len`), values (`<= max_value_len`), and per-inode count (`<= max_attrs_per_inode`), supporting `user.*` and `system.posix_acl_*` namespaces without implementing full ACL permission evaluation.
- Flush/coordinate dirty buffers before `punch_hole` and `SEEK_DATA`/`SEEK_HOLE` so dirty buffered writes (`DirtyBufferManager`) are reflected accurately in data/hole offsets.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`FilesystemProvider` extension methods, `InodeMeta.xattrs`, `AdvisoryLockManager`, `XattrLimits`).
- **Blocks:** `T0005`, `T0006`.
- **Coordination risks:** Shares `crates/fs-core/src/provider/{managed,overlay}.rs` with `T0002`; keep sparse/xattr/lock method edits disjoint from T0002's `link`/`unlink`/`rename` changes.

## Acceptance

- [x] `punch_hole` zeros deallocated byte ranges while preserving logical `size`, shrinks non-hole `blocks` and releases unreferenced extents/exclusive write budget, and `SEEK_DATA`/`SEEK_HOLE` report accurate offsets across dirty buffers, inline data, upper extents, and `Overlay` lower extents (`FS-012`).
- [x] `getxattr`/`setxattr`/`listxattr`/`removexattr` enforce `XATTR_CREATE`/`XATTR_REPLACE` and size/count bounds, preserve `user.*` and `system.posix_acl_*`, and copy up lower xattrs cleanly in `OverlayProvider` (`FS-013`).
- [x] `flock` and `fcntl` (`F_GETLK`/`F_SETLK`) detect cross-session conflicts, return `WouldBlock` on non-blocking contention, and release automatically on handle close and `BranchEpoch` rollback (`FS-014`, `INV-029`).

## Out of Scope

- Full POSIX ACL permission enforcement engine (`FS-013` evaluation remains deferred).
- `PassthroughProvider` host syscalls (`T0004`) and `Linux FUSE` `fallocate`/`lseek`/`*xattr`/`flock`/`mmap` callbacks (`T0006`).
