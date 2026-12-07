# Stage 4: Passthrough, Hardlink, POSIX Extensions, and IO Throttling

**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Ticket folder:** `.grimoire/ticket/0005-stage-4-passthrough-hardlink-and-throttling/`

## Overview

Decomposes Stage 4 (Phase 2.5 · P1 Start) into seven independently verifiable slices delivering:
1. Core `fs-core` additive POSIX extension traits, `ContainmentLevel`, lock-free `IoThrottle` (`SEC-008`), and `AdvisoryLockManager` (`FS-014`).
2. `FS-009` Hardlink & `INV-007` activation across `Managed`, `Overlay`, `DualTrackQuota`, and all 5 `MetadataStore` / `ScrubEngine` implementations.
3. Bounded POSIX extensions (`FS-012` Sparse File, `FS-013` basic Xattr, `FS-014` Advisory Lock) across `Managed` and `Overlay`.
4. Cross-platform `PassthroughProvider` in `crates/fs-platform` (`openat2` on Linux; verified root handles on Windows/macOS) with honest `ContainmentLevel` (`INV-025`).
5. Backward-compatible `.pfs` (`fs-image`) hardlink and xattr preservation across export, restore, and `Lazy Mount` (`INV-007`, `INV-014`).
6. Full integration across `Linux FUSE`, `fs-server` (`WorkspaceRegistry`, `HTTP`, `MCP`, bounded async `Throttle(deadline)`), and `fs-cli`.
7. Stage 4 Exit Gate (`TOCTOU` / symlink fuzzing, POSIX extended conformance, and `<= 3%` / `<= 5%` Fast Path latency benchmark on Windows and WSL2 `archlinux` Linux).

## Delivery Surfaces

- `crates/fs-core` (`traits`, `types`, `error`, `layout`, `io/handle`, `isolation/{quota,throttle}`, `provider/{mod,managed,overlay,advisory_lock}`, `maintenance/scrub`, `version`)
- `crates/fs-storage` (`metadata/{common,memory,route_c,route_d}`, `live_image/{dual_region,redb_single}`, `lower/host_dir`)
- `crates/fs-platform` (`passthrough/`, `fuse/{coherence,linux,stub}`)
- `crates/fs-image` (`format`, `export`, `restore`, `lazy_mount`, `portability`)
- `crates/fs-server` (`workspace_registry`, `fuse_mgr`, `http/`, `mcp/`, `runtime`)
- `crates/fs-cli` (`src/`)
- `tests/` (`conformance/`, `stage4_exit_gate/`)

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | Hardlink and `INV-007` require `FilesystemProvider::link*`, `FsError::TooManyLinks`, and `HandleRegistry`/`DualTrackQuota` unique-inode hooks |
| T0001 | T0003 | Sparse, xattr, and advisory lock implementations depend on `FilesystemProvider` extension methods, `InodeMeta.xattrs`, `FsError::WouldBlock`, and `AdvisoryLockManager` |
| T0001 | T0004 | `PassthroughProvider` implements `fs-core::FilesystemProvider` (including POSIX extensions), `ContainmentLevel`, and `IoThrottle` contracts |
| T0002 | T0005 | `.pfs` hardlink export/restore/Lazy Mount depends on `InodeMeta.nlink > 1` semantics and `INV-007` metadata invariants |
| T0003 | T0005 | `.pfs` xattr export/restore/Lazy Mount depends on `InodeMeta.xattrs` schema and bounds |
| T0002 | T0006 | `Linux FUSE`, `fs-server`, and `fs-cli` hardlink wiring consumes `ManagedProvider`/`OverlayProvider` `link` and `INV-007` |
| T0003 | T0006 | `Linux FUSE`, `fs-server`, and `fs-cli` sparse/xattr/lock wiring consumes `FS-012`/`FS-013`/`FS-014` provider methods |
| T0004 | T0006 | `WorkspaceRegistry`, `HTTP`, `MCP`, `Linux FUSE`, and `fs-cli` expose `PassthroughProvider` and `ContainmentLevel` |
| T0005 | T0006 | `fs-server` and `fs-cli` `.pfs` workflows require updated `fs-image` hardlink/xattr roundtrip support |
| T0006 | T0007 | Stage 4 Exit Gate exercises end-to-end `Passthrough`, `Linux FUSE`, `HTTP`/`MCP`/`CLI`, POSIX conformance, and Fast Path latency |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0002, T0003 | Shared edits in `crates/fs-core/src/provider/{managed,overlay}.rs` | T0002 owns `link`/`unlink`/`rename`/`nlink`/`INV-007` + `DualTrackQuota`; T0003 owns `punch_hole`/`lseek_hole`/`*xattr`/`flock`/`posix_lock`. Sequence or coordinate edits cleanly per method group |
| T0001, T0004 | `fs-core` vs `fs-platform` trait boundary | Freeze `FilesystemProvider`, `ContainmentLevel`, `IoThrottle`, and `AdvisoryLockManager` signatures in T0001 before T0004 begins |

## Recommended Order

1. **T0001** — Land `fs-core` additive POSIX extension contracts, `ContainmentLevel`, `AdvisoryLockManager`, and lock-free `IoThrottle` (`SEC-008`).
2. **Parallel Wave (`T0002`, `T0003`, `T0004`)** — Once `T0001` lands, build `FS-009` Hardlink + `INV-007` (`T0002`), `FS-012`/`FS-013`/`FS-014` in `Managed`/`Overlay` (`T0003`, coordinating on `managed.rs`/`overlay.rs`), and `PassthroughProvider` in `fs-platform` (`T0004`) concurrently.
3. **T0005** — Extend `fs-image` (`.pfs`) backward-compatibly for hardlinks and xattrs once `T0002` and `T0003` settle.
4. **T0006** — Integrate `Linux FUSE` (`link`/`fallocate`/`lseek`/`*xattr`/`flock`/`getlk`/`setlk`/`mmap`), `fs-server` (`Passthrough` + bounded async `Throttle(deadline)`), and `fs-cli`.
5. **T0007** — Run the Stage 4 Exit Gate (`TOCTOU`/symlink fuzzing, POSIX extended conformance, Fast Path latency benchmark `<= 3%` / `<= 5%`) across Windows and WSL2 `archlinux` Linux.

## Ticket Index

| Ticket | Status | File | Outcome |
| --- | --- | --- | --- |
| T0001 | Done | [T0001-core-posix-extensions-and-io-throttle-seams.md](./T0001-core-posix-extensions-and-io-throttle-seams.md) | `fs-core` POSIX traits, `ContainmentLevel`, `AdvisoryLockManager`, and lock-free `IoThrottle` (`SEC-008`) |
| T0002 | Done | [T0002-hardlink-and-inv007-across-managed-overlay-quota-and-storage.md](./T0002-hardlink-and-inv007-across-managed-overlay-quota-and-storage.md) | `FS-009` Hardlink & `INV-007` across `Managed`, `Overlay`, `DualTrackQuota`, and all 5 metadata stores |
| T0003 | Done | [T0003-sparse-file-xattr-and-advisory-lock-in-managed-and-overlay.md](./T0003-sparse-file-xattr-and-advisory-lock-in-managed-and-overlay.md) | `FS-012` Sparse File, `FS-013` Xattr, and `FS-014` Advisory Lock across `Managed` and `Overlay` |
| T0004 | Done | [T0004-passthrough-provider-openat2-and-cross-platform-containment.md](./T0004-passthrough-provider-openat2-and-cross-platform-containment.md) | `PassthroughProvider` (`openat2` on Linux + verified root handle on Windows/macOS) with `ContainmentLevel` honesty |
| T0005 | Done | [T0005-portable-image-hardlink-and-xattr-preservation.md](./T0005-portable-image-hardlink-and-xattr-preservation.md) | Backward-compatible `.pfs` export, restore, and `Lazy Mount` preservation of hardlinks and xattrs |
| T0006 | Done | [T0006-linux-fuse-daemon-and-cli-stage4-integration.md](./T0006-linux-fuse-daemon-and-cli-stage4-integration.md) | `Linux FUSE` POSIX extensions + `mmap` coherence probe, `fs-server` `Passthrough`/async `Throttle`, and `fs-cli` |
| T0007 | Done | [T0007-stage-4-exit-gate-toctou-fuzz-posix-conformance-and-fastpath-bench.md](./T0007-stage-4-exit-gate-toctou-fuzz-posix-conformance-and-fastpath-bench.md) | Stage 4 Exit Gate (`TOCTOU`/symlink fuzz, POSIX extended conformance, Fast Path `<= 3%`/`<= 5%` latency gate) |
