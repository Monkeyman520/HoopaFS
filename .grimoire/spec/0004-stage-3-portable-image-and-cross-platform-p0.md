# Stage 3: Portable Image, Native Backup, and Cross-Platform P0 Closure

**Spec ID:** 0004
**Status:** Implemented
**Date:** 2026-12-07
**Sources:** [CONSTITUTION.md](../../CONSTITUTION.md), [CONTEXT.md](../CONTEXT.md), [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), [ADR-0006](../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md), [ADR-0009](../adr/0009-freeze-pack-live-image-and-layout-thresholds.md), [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md), [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md), [spec/0002](./0002-stage-1-embedded-core-kernel.md), [spec/0003](./0003-stage-2-isolation-overlay-and-daemon.md), [proto-g-decision.md](../../docs/benchmarks/stage-0/proto-g-decision.md), and Stage 3 Phase 3 user requirements & settled decisions (`A1`–`A4`).

## Requirements

1. **Unified Scope-Tagged `.pfs` v1 Format & `64 KiB` BLAKE3 Merkle Integrity (`FMT-001`, `IMG-002`, `IMG-010`, `IMG-016`, `INV-026`, `INV-031`):**
   - Implement `crates/fs-image` producing self-contained `.pfs` v1 single-file images structured as: versioned Header (`magic`, `format_version`, `compat_features`, `incompat_features`, `ro_compat_features`, `block_size = 65536`, section offsets/lengths, `root_hash`, `header_crc32c`) → Scope-Tagged Manifest → Logical Metadata (`Inode`, `Dentry`, `Extent`, `Symlink`, and scope-specific `Branch`/`Snapshot`/`Commit`/`SyncAnchor` records) → Deduplicated Data Segments → `64 KiB` BLAKE3 Merkle Tree & Random Access Index → Integrity Footer (`footer_magic` + `root_hash`).
   - Reserve P1 `incompat_features` / `ro_compat_features` flags (`compression`, `encryption`, `incremental`) cleanly as zero in P0; fail closed with `FsError::IncompatibleFormat` or `FsError::CorruptionDetected` on unknown `incompat_features`, unsupported versions, bad CRC32C, truncated inputs, out-of-bounds length/offset bombs, root-hash mismatch, or `../` / absolute / NUL path-escape entries (`INV-026`).
   - Full image verification (`verify`) validates header, footer, manifest bounds, all `64 KiB` data blocks against the Merkle tree, and symlink/path safety.

2. **Multi-Granularity Export & Atomic Lossless Restore (`IMG-002`, `IMG-003`, `IMG-006`, `IMG-007`, `IMG-008`, `INV-014`):**
   - Support unified scope-tagged export (`ImageScope`) across six granularities:
     - `Snapshot`: exports an immutable `Snapshot` / `Commit` tree.
     - `Branch`: exports a `Branch` head state (plus branch metadata and optional commit lineage).
     - `Workspace`: exports a `Workspace`'s rooted `Namespace` view (supporting both `ManagedProvider` and `FrozenLowerOverlay` materialized logical views, enforcing `INV-012` containment).
     - `Directory`: exports an arbitrary host OS directory tree directly to `.pfs` (supporting multi-repo Git workspaces).
     - `Volume`: exports an entire `Volume` including all `Branch`es, `Snapshot`s, multi-parent `Commit` DAG (`LogicalLineageId`), and `SyncAnchor`s, referencing shared deduplicated data segments.
     - `Pool`: exports an entire `StoragePool` (all `Volume`s, `Branch`es, `Snapshot`s, `Commit` DAGs, `SyncAnchor`s, and shared deduplicated data segments).
   - Add minimal read-only enumeration methods to `fs-core::MetadataStore` (`list_volumes`, `list_commits`, `list_sync_anchors`) and implement them across all `fs-storage` metadata backends (`MemoryMetadataStore`, `RouteDMetadataStore`, `RouteCMetadataStore`, `DualRegionContainer`, `RedbSingleFileStore`) without introducing any `fs-core -> fs-image` dependency (`ADR-0001`).
   - Support verified atomic restore (`INV-014`):
     - Restore any `.pfs` scope into a target `HoopaCore` / `StoragePool` on any P0 backend (`Memory`, `Pack`, `LocalDir`, `DualRegionImage`, `RedbSingleFile`), preserving file bytes, directory hierarchy, permissions/executable bit, timestamps, symlinks, and (for `Volume`/`Pool`) full `Branch`/`Snapshot`/`Commit` DAG and `SyncAnchor` state.
     - Restore `Snapshot`, `Branch`, `Workspace`, `Directory`, or a selected `(volume, branch/snapshot)` view from `Volume`/`Pool` onto a host OS directory cleanly.
     - Failed or aborted exports/restores MUST leave zero partial visible state at the destination (`INV-004`, `INV-014`).

3. **Read-Only `Lazy Mount` & `PortableImage + Writable Overlay` (`IMG-004`, `IMG-005`, `IMG-016`, `INV-026`, `INV-029`, `INV-031`):**
   - Implement `PortableImageLower` in `crates/fs-image` implementing `fs-core::FrozenLower` with `LowerOrigin::PortableImage { image_digest }`:
     - Mounting opens and validates ONLY the Header, Manifest, Logical Metadata index, Merkle Tree, and Footer—zero upfront full-segment decompression or full-data reads (`bytes_read_ratio == 0` at mount time per `proto-g-decision.md`).
     - Multi-tree (`Volume` / `Pool`) images accept an explicit view selector (`volume_id` / `branch` / `snapshot` / `commit`) and resolve deterministically when unambiguous, rejecting ambiguous mounts clearly.
     - Random-offset `read_range` reads and verifies only the touched `64 KiB` Merkle blocks along an $O(\log N)$ proof path, detecting any 1-byte tampering immediately with `FsError::CorruptionDetected` (`INV-026`, `INV-031`), and uses a bounded verified-block cache.
   - Layer writable `OverlayProvider` (`Extent Copy-up`, `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, `Full Copy-up` fallback, `Stable Overlay Inode`) directly over `PortableImageLower` (`IMG-005`), sharing `HoopaCore`'s `DirtyBufferManager`, `L1ImmutableBlobCache`, `DualTrackQuota`, `apply_batch` (`INV-030`), and `BranchEpoch` `ESTALE` rollback (`INV-029`) without duplicating read-only `.pfs` bytes on partial writes.

4. **`NativeBackup` & Verified Restore Across All Persistent Backends (`IMG-009`, `INV-014`):**
   - Implement consistent physical `NativeBackup` (`IMG-009`) and verified restore for all persistent `fs-storage` layouts:
     - `Route D` (WAL + Checkpoint) paired with `PackSegmentStore` or `LocalDirBlobStore`
     - `Route C` (`redb`) paired with `PackSegmentStore` or `LocalDirBlobStore`
     - `DualRegionContainer` (`work.img`)
     - `RedbSingleFileStore` (`work.img`)
   - Acquire `PoolLock` coordination and flush a `TransactionGroup` durable barrier (`sync_durable` / `sync_staged`) before capturing physical metadata, WAL/checkpoint, pack segments/dir blobs, or single-file containers.
   - Emit a `backup-manifest.json` recording format version, `PoolId`, backend layout kind, `durable_revision`, and per-artifact byte lengths + BLAKE3 digests; verify every artifact before staging and atomically committing restore (`INV-014`), rejecting tampered or incomplete backups without touching the live target.

5. **Cross-Platform `PortabilityProfile` (`INV-018`), Three-Platform Parity & `GitWorkspaceDiagnostics`:**
   - Preserve canonical POSIX metadata (`mode` / executable bit, `uid`/`gid`, timestamps, UTF-8 filenames, symlink targets) internally inside `HoopaCore` and `.pfs` across Linux, macOS, and Windows.
   - Enforce strict fail-closed `PortabilityProfile` diagnostics (`INV-018`):
     - `PortabilityProfile::Portable`: rejects case-insensitive sibling collisions, Windows reserved device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`), forbidden Windows characters (`< > : " \ | ? *`), trailing dots/spaces, control characters (`< 0x20`), and Unicode NFC/NFD normalization collisions (e.g., macOS APFS NFD vs Linux/Windows NFC) on export, validation, and restore.
     - `PortabilityProfile::Native`: preserves OS-native entries internally inside `.pfs`, but host-OS directory restoration MUST fail closed with structured `PortabilityDiagnostic` errors (never silently skipping, overwriting, or mangling entries) if target host rules (case folding, reserved names, or symlink capability) cannot represent the tree losslessly.
   - Implement `GitWorkspaceDiagnostics` for export, inspect, and restore:
     - Verify multi-Git repository fidelity (`.git/` object/ref/index/config structure, uncommitted working-tree modifications, untracked files, symlinks, executable bit `0o755`).
     - Detect and report external Git dependencies (`worktree` `.git` file/`gitdir`/`commondir`, `.git/objects/info/alternates`, Git LFS pointers/`.gitattributes` filters, external-path `.gitmodules`) as structured diagnostics by default, with an opt-in `strict_git` mode that fails export/restore if any external dependency exists.

6. **Surface Integration (`crates/fs-image`, `crates/fs-cli`, `crates/fs-server`):**
   - Register `crates/fs-image` in root `Cargo.toml` depending only on `fs-core`, `fs-storage`, and workspace utility crates (`blake3`, `crc32fast`, `bytes`, `serde`, `serde_json`, `unicode-normalization` or pure deterministic NFC/NFD helper). `fs-core` MUST retain zero reverse dependencies on `fs-image` or `fs-storage` (`ADR-0001`).
   - Extend `crates/fs-cli` (`image` subcommands: `export`, `verify`, `inspect`, `restore`, `mount`; `backup` subcommands: `create`, `verify`, `restore`) supporting `--json` structured output and exit codes matching existing CLI conventions.
   - Extend `crates/fs-server` (`WorkspaceRegistry`, `HTTP` control plane, `MCP`, and `Linux FUSE`):
     - Add `OverlayLowerSpec::PortableImage { path, selector }` for `PortableImage + Writable Overlay` workspaces (`IMG-005`).
     - Add read-only `.pfs` `Lazy Mount` workspace registration (`IMG-004`) exposed via `MCP`, `HTTP`, and `Linux FUSE` (`fuser`), enforcing read-only `CapabilitySet` and sharing the daemon's bounded blocking dispatcher and `HoopaCore` cache (`INV-013`, `INV-029`).

7. **Stage 3 & P0 Exit Gate (`INV-014`, `INV-018`, `INV-026`, `INV-031`):**
   - Pass all Stage 3 exit-gate tests plus full Stage 1 & Stage 2 regression suites natively on **Windows** and inside **WSL2 `archlinux` Linux** (including real Linux FUSE over `.pfs` `Lazy Mount` and `.pfs + Writable Overlay`), and validate **macOS** case/NFD/symlink/POSIX behavior via deterministic cross-platform simulation matrices.

## Solution

Stage 3 adds `crates/fs-image` as the portable image, `NativeBackup`, cross-platform portability diagnostic, and Git inspection engine sitting alongside `fs-storage` above `fs-core`, then wires it into `fs-cli` and `fs-server` through existing `HoopaCore` and `FrozenLower` contracts.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| `MetadataEnumerationSeam` | `fs-image` → `fs-core::MetadataStore` (`fs-storage` impls) | `VolumeId` / `BranchId` / `SnapshotId` / read-only `list_volumes`, `list_commits`, `list_sync_anchors` | Complete consistent read-only inspection of pool objects, DAG commits, and sync anchors without coupling `fs-core` to `fs-image` |
| `PfsFormatAndMerkleCodec` | `fs-image::format` / `fs-image::merkle` → `.pfs` file | `FMT-001` header validation, `64 KiB` chunking, bounded offsets, feature bitmasks | Canonical encode/decode, `O(log N)` Merkle inclusion proofs, and fail-closed rejection of tampered or malformed images (`INV-026`, `INV-031`) |
| `PortableImageLower` | `fs-core::OverlayProvider` / `fs-server` → `fs-image::lazy_mount` (`FrozenLower`) | `LowerOrigin::PortableImage`, optional view selector, `(lower_ino, offset, len)` | `Lazy Mount` metadata/dentry lookups and `O(log N)` Merkle-verified `read_range` without scanning unread segments (`IMG-004`, `IMG-005`) |
| `NativeBackupEngine` | `fs-image::backup` / `fs-cli` → `fs-storage` backends + `PoolLock` + `TxgCoordinator` | Persistent pool root + backend kind (`Route D`/`Route C` + `Pack`/`Dir`, `DualRegion`, `RedbSingleFile`) | Durable barrier snapshot, `backup-manifest.json` with BLAKE3 digests, and verified atomic restore (`IMG-009`, `INV-014`) |
| `PortabilityAndGitInspector` | `fs-image::{portability, git_diag}` → Export / Restore / CLI / Server | `PortabilityProfile` (`Native`/`Portable`), target host constraints, `strict_git` flag | Fail-closed `PortabilityDiagnostic`s (`INV-018`) and structured `GitWorkspaceDiagnostics` for multi-repo `.git` & external deps |
| `CliImageAndBackupSurface` | `crates/fs-cli` → `fs-image` + `fs-storage::open_pool` | `image {export,verify,inspect,restore,mount}` and `backup {create,verify,restore}` CLI args | Scriptable human/`--json` CLI control over `.pfs` images and native backups |
| `DaemonPortableImageSurface` | `crates/fs-server` (`WorkspaceRegistry`, `HTTP`, `MCP`, `Linux FUSE`) → `fs-image::PortableImageLower` + `OverlayProvider` | `OverlayLowerSpec::PortableImage` or read-only `.pfs` mount spec + admin/capability tokens | Unified multi-protocol `.pfs` `Lazy Mount` (RO) and `.pfs + Writable Overlay` (`Extent Copy-up`, `ESTALE` rollback, `INV-013`, `INV-029`) |

## End-to-End Tests

### Multi-Granularity `.pfs` Export & Cross-Backend Atomic Restore (`INV-014`)
- **Given:** A `Pack + Route D` `StoragePool` holding multiple `Volume`s, `Branch`es, `Snapshot`s, multi-parent `Commit` DAG (`LogicalLineageId`), `SyncAnchor`s, symlinks, and executable files.
- **When:** Exporting at `Snapshot`, `Branch`, `Workspace`, `Directory`, `Volume`, and `Pool` scopes into `.pfs` files and restoring into `DualRegionImage`, `RedbSingleFile`, `Memory`, and a fresh `Pack` pool (plus injecting a simulated failure mid-restore).
- **Then:** All restored pools match exported file bytes, permissions, symlinks, `Branch`/`Snapshot`/`Commit` DAGs, and `SyncAnchor`s identically (`INV-014`), and the failed restore leaves zero partial visible state at the target.

### `Lazy Mount` $O(\log N)$ Verification & Adversarial Tamper Rejection (`INV-026`, `INV-031`)
- **Given:** Valid multi-megabyte `.pfs` images (including a `Volume`-scoped image) alongside mutated variants with: (a) 1-byte flip inside a single `64 KiB` data block, (b) unknown `incompat_features` flag, (c) `../` path traversal in manifest, (d) oversized manifest/segment length bomb, and (e) truncated footer/data.
- **When:** Opening `PortableImageLower` (`Lazy Mount`) and performing targeted random `read_range` reads on valid and tampered offsets.
- **Then:** Cold mount reads only Header/Manifest/Metadata/Merkle/Footer (`0` unread data-segment bytes touched), valid reads pass $O(\log N)$ Merkle verification, a 1-byte block flip is caught on the first read touching that block (`INV-031`), and all malformed/adversarial inputs fail closed before serving data (`INV-026`).

### `PortableImage + Writable Overlay` Across `MCP`, `Linux FUSE` (WSL2), and `HTTP` (`IMG-005`, `INV-013`, `INV-029`)
- **Given:** `fs-server` mounting both a read-only `.pfs` `Lazy Mount` workspace and a `.pfs + Writable Overlay` workspace (`OverlayLowerSpec::PortableImage`) containing multi-megabyte files, shared across `MCP`, `HTTP`, and WSL2 `archlinux` `Linux FUSE`.
- **When:** Clients attempt writes on the read-only `.pfs` workspace, perform `Extent Copy-up` partial 4 KiB overwrites and `Whiteout`/`OpaqueDir` mutations on the writable overlay across `HTTP` / `MCP` / `FUSE`, and trigger a `Branch` `Rollback`.
- **Then:** Writes to the read-only `.pfs` mount are rejected; `Extent Copy-up` writes only modified upper extents while reads assemble merged `.pfs` + upper bytes cleanly (`INV-013`); and `Rollback` increments `BranchEpoch`, invalidates FUSE caches, and returns `ESTALE` to stale handles (`INV-029`).

### `NativeBackup` Consistency & Verified Restore Across All Persistent Backends (`IMG-009`, `INV-014`)
- **Given:** Four populated persistent pools (`Route D + Pack`, `Route C + LocalDir`, `DualRegionContainer`, `RedbSingleFile`) with active TXG history and snapshots.
- **When:** Creating `NativeBackup` bundles with `backup-manifest.json`, verifying intact and 1-byte-corrupted backup bundles, and restoring into fresh locations.
- **Then:** Intact backups verify and restore every pool identically to its durable barrier state (`INV-014`); corrupted or missing-artifact backups are rejected cleanly without corrupting live targets.

### Multi-Git Workspace Carry/Restore & External Dependency Diagnostics (`INV-018`)
- **Given:** A workspace containing multiple independent Git repositories (committed history, staged/unstaged edits, untracked files, symlinks, executable `0o755` scripts) plus test fixtures carrying Git `worktree` pointers, `.git/objects/info/alternates`, LFS pointers, and external submodules.
- **When:** Exporting to `.pfs`, running `inspect` / `verify`, and restoring to both `StoragePool` and host directory under default and `strict_git` modes across Windows and WSL2 Linux.
- **Then:** All self-contained multi-Git repositories pass `git status`, `git log`, `git diff`, symlink, and executable-bit checks identically after restore; external Git dependencies emit accurate `GitWorkspaceDiagnostics` by default and reject export/restore cleanly under `strict_git`.

### Three-Platform `PortabilityProfile` & P0 Parity (`INV-018`, `INV-025`)
- **Given:** Trees exercising Windows reserved names (`CON`, `NUL`, `aux.txt`), forbidden chars (`:`), trailing dots/spaces, case collisions (`ReadMe.md` vs `readme.md`), and macOS APFS NFD vs Linux/Windows NFC normalization collisions (`café.txt` decomposed vs composed).
- **When:** Evaluating `PortabilityProfile::Portable` vs `PortabilityProfile::Native` during `.pfs` export, validation, and host-directory restore across Windows, WSL2 Linux, and macOS simulation targets.
- **Then:** `Portable` rejects every cross-platform hazard with structured `PortabilityDiagnostic`s; `Native` preserves canonical entries inside `.pfs` but fails closed (zero silent overwrites or skipped entries) whenever host restoration cannot losslessly represent an entry (`INV-018`).

## Decisions

- **Choice:** Use a single unified scope-tagged `.pfs` v1 format (`Snapshot`, `Branch`, `Volume`, `Pool`, `Workspace`, `Directory`) preserving `Branch`/`Snapshot`/`Commit` DAG and `SyncAnchor`s for `Volume`/`Pool` over `64 KiB` BLAKE3 Merkle-indexed deduplicated segments.
  - **Reason/source:** Settled decision `A1`; [ADR-0006](../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md), [ADR-0010](../adr/0010-freeze-portable-image-recovery-and-remote-contracts.md), [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md).
- **Choice:** Cover all persistent `fs-storage` backends (`Route D` + `Pack`/`Dir`, `Route C` + `Pack`/`Dir`, `DualRegionContainer`, `RedbSingleFile`) in `NativeBackup` (`IMG-009`) under `PoolLock` + TXG durable barrier with BLAKE3 `backup-manifest.json`.
  - **Reason/source:** Settled decision `A2`; [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md), `CONSTITUTION.md` Article 2 §1.
- **Choice:** Enforce strict fail-closed `PortabilityProfile` (`INV-018`) and default `GitWorkspaceDiagnostics` + opt-in `strict_git` mode.
  - **Reason/source:** Settled decision `A3`; [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md), `CONSTITUTION.md` Article 3 §5.
- **Choice:** Deliver full Stage 3 surface closure (`crates/fs-image`, `crates/fs-cli`, `crates/fs-server`) with native Windows + WSL2 Linux (incl. FUSE) verification and deterministic macOS portability simulation.
  - **Reason/source:** Settled decision `A4`; [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md).
- **Choice (Explicit Low-Risk Assumptions):**
  - Export, `NativeBackup`, and restore stage outputs into temporary files/directories with `sync_all()` + atomic rename/swap so interrupted operations leave zero partial destination state (`INV-014`).
  - Manifest and metadata records use canonical deterministic encoding/ordering so exporting unchanged immutable trees yields reproducible image digests.
  - Read-only `.pfs` `Lazy Mount` workspaces in `fs-server` may be served either via a dedicated read-only `PortableImageProvider` over `PortableImageLower` or via `OverlayProvider` paired with read-only `CapabilitySet::read_only()` (with zero upper writes), provided `MCP`, `HTTP`, and `Linux FUSE` enforce read-only semantics (`EROFS` / `PermissionDenied`) identically without creating phantom upper mutations.
  - When restoring `.pfs` symlinks onto a Windows host lacking symlink privileges, `Native` host-directory restore fails closed with a structured `PortabilityDiagnostic` (never silently converting symlinks to empty files or skipping them), whereas restoring into a HoopaFS `StoragePool` succeeds identically across all three platforms (`INV-018`).

## Out of Scope

- P1 image extensions: independent data-segment compression (`IMG-011`), full image encryption (`IMG-012`), incremental images (`IMG-013`), and remote S3 Range Read (`IMG-014`).
- P1 portability/platform extensions: `PortabilityProfile::Mapped` lossy/remapped host restoration, macOS `macFUSE`/NFS and Windows `WinFsp` native OS kernel mounts.
- Deferred P1/Phase 2.5 core features: `FS-009` Hardlink, `Passthrough` provider, `SEC-008` IOPS/bandwidth quotas, and Stage 4–6 Sync/Merge/Distributed subsystems.

## Future Evolution

- Reserve bit positions in `.pfs` `FMT-001` `incompat_features` / `ro_compat_features` and a fixed crypto bootstrap slot in the v1 header so Stage 4 (`IMG-012` full encryption, `SYN-003`–`SYN-005` missing-blob sync) and Stage 5 (`IMG-011` compression, `IMG-014` remote S3 Range Read) reuse the `64 KiB` BLAKE3 Merkle block index without format ambiguity.
