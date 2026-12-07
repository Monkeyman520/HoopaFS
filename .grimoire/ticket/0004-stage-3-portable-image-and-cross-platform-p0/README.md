# Stage 3: Portable Image, Native Backup, and Cross-Platform P0 Closure

**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Ticket folder:** .grimoire/ticket/0004-stage-3-portable-image-and-cross-platform-p0/

## Overview

Stage 3 (Phase 3) delivers single-file `.pfs` portability (`crates/fs-image`), consistent `NativeBackup` across all persistent backends (`IMG-009`), strict fail-closed cross-platform `PortabilityProfile` (`INV-018`) and `GitWorkspaceDiagnostics`, and full integration into `crates/fs-cli` and `crates/fs-server` (`MCP`, `Linux FUSE`, `HTTP`) to close all P0 requirements across Linux, macOS, and Windows while preserving `fs-core`'s zero reverse-dependency boundary ([ADR-0001](../../adr/0001-core-architecture-and-module-boundaries.md)).

## Delivery Surfaces

- `Cargo.toml` — workspace registration for `crates/fs-image` and shared dependencies (`blake3`, `crc32fast`, `bytes`, `serde`, `serde_json`, `unicode-normalization` if selected).
- `crates/fs-core` — additive read-only `MetadataStore` enumeration (`list_volumes`, `list_commits`, `list_sync_anchors`) and `FormatHeader` alignment (`FMT-001`), retaining zero dependency on `fs-image` or `fs-storage`.
- `crates/fs-storage` — `list_volumes`, `list_commits`, `list_sync_anchors` implementations across `MemoryMetadataStore`, `RouteDMetadataStore`, `RouteCMetadataStore`, `DualRegionContainer`, and `RedbSingleFileStore`, plus backup layout/lock helpers where needed.
- `crates/fs-image` — `.pfs` v1 codec & `64 KiB` BLAKE3 Merkle tree, `PortabilityProfile` validator & `GitWorkspaceDiagnostics`, multi-granularity export/verify/atomic restore, `PortableImageLower` (`FrozenLower` + `O(log N)` `Lazy Mount`), and `NativeBackup` across all four persistent layouts.
- `crates/fs-cli` — `image` (`export`, `verify`, `inspect`, `restore`, `mount`) and `backup` (`create`, `verify`, `restore`) commands with `--json` output and structured exit codes.
- `crates/fs-server` — `WorkspaceRegistry`, `HTTP` control plane, `MCP`, and `Linux FUSE` support for read-only `.pfs` `Lazy Mount` workspaces and `OverlayLowerSpec::PortableImage` writable overlays (`INV-013`, `INV-029`).
- `tests/` — Stage 3 & P0 closure exit-gate tests (`INV-014`, `INV-018`, `INV-026`, `INV-031`, multi-Git carry/restore, adversarial `.pfs` rejection, native Windows + WSL2 Linux/FUSE + deterministic macOS portability simulation).

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | Portability and Git diagnostic inspection consumes `.pfs` manifest/entry types and `MetadataStore` enumeration contracts |
| T0001 | T0003 | Multi-granularity `.pfs` export, verify, and restore require the `.pfs` v1 binary/Merkle codec and `MetadataStore` enumeration |
| T0001 | T0004 | `PortableImageLower` (`Lazy Mount`) relies on the `.pfs` v1 parser, Random Access Index, and `64 KiB` BLAKE3 Merkle verifier |
| T0001 | T0005 | `NativeBackup` requires `crates/fs-image` workspace scaffolding and `MetadataStore` / `fs-storage` pool inspection contracts |
| T0002 | T0003 | Export and restore must invoke `PortabilityProfile` enforcement and `GitWorkspaceDiagnostics` before committing `.pfs` or host-directory state |
| T0003 | T0006 | `fs-cli` `image` commands wrap multi-granularity `.pfs` export, verify, inspect, and restore |
| T0004 | T0006 | `fs-cli mount` and `fs-server` (`WorkspaceRegistry` / `HTTP` / `MCP` / `FUSE`) bind `PortableImageLower` and `OverlayLowerSpec::PortableImage` |
| T0005 | T0006 | `fs-cli` `backup` commands expose `NativeBackup` create, verify, and restore |
| T0006 | T0007 | The Stage 3 P0 exit gate tests end-to-end `fs-image`, `fs-cli`, and `fs-server` (`MCP`, `Linux FUSE`, `HTTP`) integration |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0001, T0002, T0003, T0004, T0005 | Shared `crates/fs-image/Cargo.toml` and `crates/fs-image/src/lib.rs` | T0001 creates `crates/fs-image` crate skeleton and module declarations; T0002/T0003/T0004/T0005 own distinct submodules (`portability`/`git_diag`, `export`/`restore`, `lazy_mount`, `backup`) |
| T0001, T0005 | Shared `crates/fs-storage` files | T0001 adds only `list_volumes`/`list_commits`/`list_sync_anchors` to `metadata/` and `live_image/`; T0005 adds backup inspection/snapshot hooks without altering metadata store semantics |
| T0003, T0004, T0005, T0006 | Shared `crates/fs-cli` and `crates/fs-server/src/workspace_registry.rs` | Sequence T0006 strictly after T0003, T0004, and T0005 so CLI and daemon wiring consumes settled `fs-image` APIs |

## Recommended Order

1. **T0001** — Establish `crates/fs-image` scaffold, `.pfs` v1 codec + `64 KiB` BLAKE3 Merkle engine, and additive `MetadataStore` enumeration across `fs-core` & `fs-storage`.
2. **Parallel Wave (`T0002`, `T0004`, `T0005`)** — Once T0001 lands, develop `PortabilityProfile` + `GitWorkspaceDiagnostics` (`T0002`), `PortableImageLower` `Lazy Mount` + `Writable Overlay` (`T0004`), and `NativeBackup` (`T0005`) in parallel across separate submodules.
3. **T0003** — Complete multi-granularity `.pfs` export, verify, and atomic cross-backend/host restore combining T0001 and T0002.
4. **T0006** — Wire `fs-cli` (`image`, `backup`) and `fs-server` (`WorkspaceRegistry`, `HTTP`, `MCP`, `Linux FUSE`) over T0003, T0004, and T0005.
5. **T0007** — Run the cross-platform Stage 3 & P0 closure exit gate across Windows, WSL2 Linux (including kernel FUSE), and deterministic macOS portability simulation.

## Ticket Index

| Ticket | File | Outcome |
| --- | --- | --- |
| T0001 | [T0001-pfs-format-blake3-merkle-codec-and-core-enumeration-seams.md](./T0001-pfs-format-blake3-merkle-codec-and-core-enumeration-seams.md) | `.pfs` v1 codec, `64 KiB` BLAKE3 Merkle tree, adversarial validation, and `MetadataStore` enumeration |
| T0002 | [T0002-portability-profile-validator-and-git-workspace-diagnostics.md](./T0002-portability-profile-validator-and-git-workspace-diagnostics.md) | Strict fail-closed `PortabilityProfile` checks and `GitWorkspaceDiagnostics` (`INV-018`) |
| T0003 | [T0003-multi-granularity-pfs-export-verify-and-atomic-restore.md](./T0003-multi-granularity-pfs-export-verify-and-atomic-restore.md) | Multi-granularity export (`Snapshot`/`Branch`/`Volume`/`Pool`/`Workspace`/`Directory`), verify, and atomic restore (`INV-014`) |
| T0004 | [T0004-lazy-mount-frozen-lower-and-portable-writable-overlay.md](./T0004-lazy-mount-frozen-lower-and-portable-writable-overlay.md) | `PortableImageLower` `FrozenLower` (`O(log N)` Merkle `Lazy Mount`) and `.pfs + Writable Overlay` (`INV-026`, `INV-031`) |
| T0005 | [T0005-native-backup-and-verified-restore-across-persistent-backends.md](./T0005-native-backup-and-verified-restore-across-persistent-backends.md) | `NativeBackup` (`IMG-009`) and verified restore across all 4 persistent backend layouts (`INV-014`) |
| T0006 | [T0006-cli-and-daemon-portable-image-and-backup-integration.md](./T0006-cli-and-daemon-portable-image-and-backup-integration.md) | `fs-cli` `image`/`backup` commands and `fs-server` `.pfs` `Lazy Mount` & `OverlayLowerSpec::PortableImage` integration |
| T0007 | [T0007-stage-3-p0-exit-gate-cross-platform-git-and-adversarial-tests.md](./T0007-stage-3-p0-exit-gate-cross-platform-git-and-adversarial-tests.md) | Stage 3 & P0 exit gate (`INV-014`/`018`/`026`/`031`, multi-Git carry/restore, Windows + WSL2 FUSE + macOS matrix) |
