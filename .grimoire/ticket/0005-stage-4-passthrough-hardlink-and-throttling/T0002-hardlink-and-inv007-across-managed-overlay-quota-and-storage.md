# `Hardlink` (`FS-009`) and `INV-007` Activation Across `Managed`, `Overlay`, Quota, and Storage

**Ticket ID:** T0002
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Activate full `Hardlink` (`FS-009`) support and `INV-007` link-count consistency across `ManagedProvider`, `OverlayProvider` (`Metadata Copy-up` preserving `Stable Overlay Inode`), `DualTrackQuota` (unique-inode billing), and `MetadataStore::verify_integrity()` / `ScrubEngine` across all 5 storage/live-image backends.

## Affected Surfaces

- `crates/fs-core/src/provider/managed.rs` — implement `link()` / `link_in_dir()` in `MutationPlan` (atomically incrementing `InodeMeta.nlink` and adding `PutDentry` with `ReadCheck` predicates); update `unlink()` / `unlink_in_dir()` and `rename()` overwrite to decrement `nlink` when `nlink > 1` and only delete inode/retire blobs (or mark open-unlinked) when `nlink` reaches `0`; forbid directory hardlinks (`EPERM` / `IsADirectory`) and cross-branch links.
- `crates/fs-core/src/provider/overlay.rs` — implement `link()` / `link_in_dir()`: if source exists only in `FrozenLower`, perform `Metadata Copy-up` preserving `OVERLAY_LOWER_INO_BASE | lower_ino` (`Stable Overlay Inode`) first, then attach new upper dentry and increment `nlink`; update `unlink` to decrement `nlink` and maintain `Whiteout` masking properly.
- `crates/fs-core/src/isolation/quota.rs` & `crates/fs-core/src/io/handle.rs` — enforce unique-inode accounting in `DualTrackQuota`: `link()` charges `0` logical bytes, `0` logical inodes, and `0` exclusive write bytes; `unlink()` / final open-unlinked close deducts logical bytes, inode count, and exclusive write bytes only when the last link and last open handle are gone (`INV-008`).
- `crates/fs-core/src/maintenance/scrub.rs` & `crates/fs-storage/src/{metadata/{common,memory,route_c,route_d},live_image/{dual_region,redb_single}}.rs` — replace the P0 `nlink != 1` integrity rule with true `INV-007` validation (`inode.nlink == live_dentry_count`, directory `nlink` rule, zero unreferenced persisted inodes).

## Approach

- Track per-inode reference counts accurately in `MutationPlan` (`PutInode` with updated `nlink` + `PutDentry`/`DeleteDentry`) using optimistic `ReadCheck::InodeExists` + `ReadCheck::DentryExists` + `ReadCheck::DentryAbsent` checks so concurrent `link`/`unlink`/`rename` operations cannot drift `nlink`.
- Update `HandleRegistry::close` cleanup path so open-unlinked inodes (`INV-008`) only subtract quota and retire blobs when `nlink == 0` AND active open handle count drops to `0` within the same `BranchEpoch`.
- Update existing Stage 1/2 tests that asserted `link() -> ENOTSUP` (e.g., `t0005_managed_fastpath.rs`) to verify `FS-009` and `INV-007` instead.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`FilesystemProvider::link_in_dir`, `TooManyLinks`, `HandleRegistry` contracts).
- **Blocks:** `T0005`, `T0006`.
- **Coordination risks:** Shares `crates/fs-core/src/provider/{managed,overlay}.rs` with `T0003`; T0002 owns `link`/`unlink`/`rename`/`nlink` & `DualTrackQuota` paths while T0003 owns sparse/xattr/advisory-lock methods.

## Acceptance

- [x] `ManagedProvider` and `OverlayProvider` create, stat, read, write, rename, and unlink multi-linked files (`nlink >= 2`) cleanly, preserving `Stable Overlay Inode` across lower-to-upper hardlink copy-up.
- [x] Hardlinking directories fails with `PermissionDenied` / `IsADirectory`; cross-branch hardlinks are rejected.
- [x] `DualTrackQuota` reports `0` additional `logical_bytes`, `logical_inodes`, and `exclusive_write_bytes` on `link()`, and releases them only when `nlink == 0` and all open handles close (`INV-008`).
- [x] `MetadataStore::verify_integrity()` and `ScrubEngine::run_scrub()` pass `INV-007` on multi-linked trees and detect artificial `nlink` / dentry mismatches across all 5 stores (`Memory`, `RouteD`, `RouteC`, `DualRegion`, `RedbSingleFile`).

## Out of Scope

- `PassthroughProvider` `linkat` (`T0004`), `.pfs` hardlink serialization (`T0005`), and `Linux FUSE` `link` wiring (`T0006`).
