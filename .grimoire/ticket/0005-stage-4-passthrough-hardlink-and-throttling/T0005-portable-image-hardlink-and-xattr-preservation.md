# Backward-Compatible `.pfs` Hardlink and Xattr Preservation (`fs-image`)

**Ticket ID:** T0005
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Extend `crates/fs-image` (`.pfs` export, verify, restore, and `PortableImageLower` `Lazy Mount`) backward-compatibly to preserve hardlink topology (`FS-009` / `INV-007`) and extended attributes (`FS-013`), ensuring `INV-014` + `INV-007` consistency across `.pfs` -> `StoragePool` and `.pfs` -> host OS roundtrips while keeping existing Stage 3 `.pfs` v1 archives readable.

## Affected Surfaces

- `crates/fs-image/src/format.rs` — add `#[serde(default)]` `xattrs: BTreeMap<String, Vec<u8>>` and canonical hardlink/inode metadata (`nlink`, shared `inode_id` references across `PfsDirEntry` / `PfsEntry`, plus optional `FEATURE_COMPAT_HARDLINK_XATTR` in `compat_features`), keeping `KNOWN_INCOMPAT_FEATURES` unchanged so Stage 3 `.pfs` v1 readers/images stay compatible.
- `crates/fs-image/src/export.rs` — capture shared `InodeId` hardlink topology (`Snapshot`, `Branch`, `Workspace`, `Directory`, `Volume`, `Pool`) without duplicating file payload segments for multiple dentries pointing to the same inode; export bounded `xattrs`.
- `crates/fs-image/src/restore.rs` — restore multi-linked dentries as true `FS-009` hardlinks (`link` / `link_in_dir`) and restore `xattrs` into target `StoragePool` (`INV-007`, `INV-014`); when restoring onto a host OS directory, create OS hardlinks and xattrs where supported, or fail closed with structured `PortabilityDiagnostic` under `PortabilityProfile` when target host constraints prevent lossless restoration (`INV-018`).
- `crates/fs-image/src/lazy_mount.rs` & `crates/fs-image/src/portability.rs` — expose `nlink`, `xattrs` (`getxattr`/`listxattr`), and sparse/non-hole sizes via `PortableImageLower` (`FrozenLower`) while preserving $O(\log N)$ Merkle verification (`INV-026`, `INV-031`).

## Approach

- Group exported file entries by canonical source `(InodeId)` (for pool/workspace scopes) or `(dev, ino)` (for host directory export) so multiple paths pointing to the same inode share one `PfsEntry` data payload and restore via `link_in_dir` rather than creating separate independent files.
- Use additive `#[serde(default)]` fields and `compat_features` flags so pre-Stage-4 `.pfs` v1 files deserialize cleanly with `nlink = 1` and empty `xattrs`.
- Validate hardlink counts and bounded xattr constraints during `verify` so corrupted/crafted `.pfs` images with inconsistent `nlink` or oversized xattrs fail closed (`INV-026`).

## Dependencies and Coordination

- **Blocked by:** `T0002` (`FS-009` `link_in_dir` & `INV-007`), `T0003` (`InodeMeta.xattrs` & `FrozenLower` xattr methods).
- **Blocks:** `T0006`.
- **Coordination risks:** Coordinate `PortabilityDiagnostic` extensions cleanly without breaking Stage 3 `PortabilityProfile` tests.

## Acceptance

- [x] Exporting a pool/workspace/host directory containing multi-linked files (`nlink = 3`) and `user.*`/`system.posix_acl_*` xattrs to `.pfs` deduplicates shared-inode payload segments and passes `verify`.
- [x] Restoring `.pfs` into `StoragePool` and host OS directories preserves identical `InodeId` sharing (`nlink == 3`), `xattrs`, and passes `ScrubEngine` `INV-007` + `INV-014` checks.
- [x] `PortableImageLower` (`Lazy Mount`) exposes accurate `nlink` and xattrs both directly and beneath writable `OverlayProvider` (including copy-up of hardlinked lower files).
- [x] Existing Stage 3 `.pfs` v1 test fixtures open, verify, `Lazy Mount`, and restore without regression.

## Out of Scope

- `.pfs` segment compression (`IMG-011`) or encryption (`IMG-012`).
