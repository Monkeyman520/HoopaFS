# Stage 4: Passthrough Provider, Hardlink, POSIX Extensions, and IO Throttling (Phase 2.5 · P1 Start)

**Spec ID:** 0005
**Status:** Implemented
**Date:** 2026-12-07
**Sources:** [CONSTITUTION.md](../../CONSTITUTION.md), [CONTEXT.md](../CONTEXT.md), [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), [ADR-0004](../adr/0004-rollback-epoch-revocation-and-gc-safety.md), [ADR-0005](../adr/0005-dual-track-quota-and-agent-primitives.md), [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md), [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md), [spec/0004](./0004-stage-3-portable-image-and-cross-platform-p0.md), Baseline v0.3 (§4.1, §4.2, §4.5, §5.2, §12.2–12.3, §16.1, §17 Phase 2.5, §19.1), Phase 0 Benchmark Spec (`BENCHMARK` §1, §5), and Stage 4 settled decisions.

## Requirements

1. **`PassthroughProvider` & Cross-Platform Containment Honesty (`ADR-0001`, `ADR-0002`, `ADR-0015`, `INV-011`, `INV-012`, `INV-021`, `INV-025`):**
   - Implement `PassthroughProvider` in `crates/fs-platform` realizing `fs-core::FilesystemProvider`, keeping `fs-core` strictly free of OS syscall and platform crates (`ADR-0001`).
   - **Linux Containment (`ContainmentLevel::KernelAtomicOpenat2`):** Anchor all path traversal, open, lookup, metadata, and file/dir mutation operations on an open root directory `OwnedFd` using `openat2` (`RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS`) and `dirfd`-anchored `*at` syscalls (`openat2`, `fstatat`, `mkdirat`, `unlinkat`, `renameat2`, `symlinkat`, `readlinkat`, `linkat`, `ftruncate`, `utimensat`). If the host kernel rejects `openat2` (e.g. `ENOSYS`), fail closed with `FsError::CapabilityUnsupported` / `FsError::NotSupported` (`INV-025`) rather than falling back to non-atomic path joins.
   - **Windows & macOS Containment (`ContainmentLevel::BestEffortHandleVerified`):** Implement controlled root-handle verification on Windows (`CreateFileW` root directory handle, reparse-point/junction checks, `GetFinalPathNameByHandleW` prefix containment) and macOS (`openat` with `O_NOFOLLOW` + `fcntl(F_GETPATH)` containment), and declare `ContainmentLevel::BestEffortHandleVerified` explicitly via provider capability metadata. Any caller/policy requiring `StrictKernelContainment` MUST fail closed with `FsError::CapabilityUnsupported` (`INV-025`).
   - **Unified Security & Honest Unsupported Versioning:** Every `PassthroughProvider` call (including handle-based fast-path operations) MUST enforce `Namespace::check_session_workspace`, `CapabilityRegistry` revocation (`INV-011`, `INV-021`), `DualTrackQuota` concurrency permits (`SEC-009`), and `IoThrottle` (`SEC-008`). Versioning operations not supported on passthrough host directories (`Snapshot`, `Branch`, `Rollback`, `EphemeralTurnCheckpoint`) MUST return explicit `FsError::NotSupported` (`ENOTSUP`).
   - **Protocol & CLI Surface:** Expose `PassthroughProvider` across `WorkspaceRegistry`, `fs-cli`, `MCP`, `HTTP`, and `Linux FUSE` sharing the daemon's bounded blocking dispatcher and auth/quota/throttle controls.

2. **`Hardlink` (`FS-009`) & `INV-007` Activation End-to-End:**
   - Replace the P0 `link() -> ENOTSUP` stub and `nlink == 1` invariant across the full stack:
     - **`ManagedProvider`:** Support `link()` / `link_in_dir()` for regular files (and symlinks if same-branch), incrementing `InodeMeta.nlink` atomically with `PutDentry` in a single `MutationPlan` (`ReadCheck::DentryExists`, `ReadCheck::DentryAbsent`, `ReadCheck::InodeExists`, `ReadCheck::BranchEpochMatches`). Directory hardlinks MUST fail with `FsError::PermissionDenied` / `FsError::IsADirectory` (`EPERM`); cross-branch/cross-workspace hardlinks MUST fail (`INV-006`, `INV-011`).
     - **`OverlayProvider`:** Hardlinking a lower-only inode MUST first execute `Metadata Copy-up` preserving `Stable Overlay Inode` identity (`OVERLAY_LOWER_INO_BASE | lower_ino`) into the upper branch before adding the new upper dentry and incrementing `nlink`; hardlinking directories fails with `EPERM`. `unlink()` decrements `nlink`, emits a `Whiteout` when masking a lower entry, and retains open-unlinked inode data until the last open handle closes within the same `BranchEpoch` (`INV-008`).
     - **`PassthroughProvider`:** Support `link()` / `link_in_dir()` via root-anchored `linkat` (with containment verification of both source and destination parent/names), rejecting directories (`EPERM`) and cross-root/cross-device links cleanly.
     - **`DualTrackQuota` (`SEC-007`):** Bill `Workspace Logical Quota` (`logical_bytes`, `logical_inodes`) and `Exclusive Write Budget` by **unique inode**, not per dentry: `link()` adds `0` logical bytes, `0` logical inodes, and `0` exclusive write bytes; `unlink()` subtracts logical/exclusive bytes only when `nlink` reaches `0` (and after the final open handle closes when open-unlinked).
     - **`INV-007` Integrity & `ScrubEngine`:** Replace the P0 `nlink != 1` check in `MetadataStore::verify_integrity()` across all 5 stores (`MemoryMetadataStore`, `RouteDMetadataStore`, `RouteCMetadataStore`, `DualRegionContainer`, `RedbSingleFileStore`) and `ScrubEngine` with true `INV-007` checks: every live inode referenced by `k >= 1` dentries has `inode.nlink == k`, no directory has `nlink > 1` (excluding `.`/`..` synthetic links), and unlinked inodes (`dentry_count == 0`) are absent from persisted metadata unless open-unlinked in active state.
     - **`.pfs` Portable Image Compatibility (`fs-image`):** Preserve hardlink topology (`nlink > 1` shared `InodeId` / canonical inode mapping across multiple dentries) and `xattrs` backward-compatibly across `.pfs` export, `verify`, `PortableImageLower` (`Lazy Mount`), `StoragePool` restore (`INV-007`, `INV-014`), and host OS restore (`PortabilityProfile` diagnostics on target filesystems unable to create hardlinks, `INV-018`).

3. **Bounded POSIX Extensions (`FS-012`, `FS-013`, `FS-014`, `FS-015`):**
   - **`FS-012` Sparse File:**
     - Support `punch_hole` / `fallocate` (zeroing/deallocating aligned/unaligned ranges while preserving file `size` or extending size when non-punch allocate) and `lseek` `SEEK_DATA` / `SEEK_HOLE` across `ManagedProvider`, `OverlayProvider` (`Extent Copy-up` / upper hole masking over lower extents), `PassthroughProvider`, and `Linux FUSE` (`fallocate`, `lseek`).
     - Maintain accurate allocated vs logical size (`blocks` / non-hole bytes) so punching holes frees unreferenced upper extents/blobs on TXG commit/GC and credits `Exclusive Write Budget` accurately while preserving `Workspace Logical Quota` (`size`) unless `truncate` shrinks the file.
   - **`FS-013` Basic Xattr:**
     - Support `getxattr`, `setxattr` (`XATTR_CREATE` / `XATTR_REPLACE` flags), `listxattr`, and `removexattr` on `ManagedProvider`, `OverlayProvider` (copying up lower xattrs on first upper mutation), `PassthroughProvider`, `Linux FUSE`, and `.pfs` (`fs-image`).
     - Enforce bounded per-inode xattr limits (default configurable bounds: max key length `255` bytes, max value size `64 KiB`, max `64` attributes per inode), rejecting oversized inputs with `InvalidArgument` / `QuotaExceeded` (`ENOSPC`/`ERANGE`/`E2BIG`), and store/passthrough `user.*` and `system.posix_acl_*` namespaces without implementing full POSIX ACL permission evaluation.
   - **`FS-014` POSIX Advisory Lock:**
     - Implement `AdvisoryLockManager` in `fs-core` supporting whole-file (`flock` shared/exclusive/non-blocking) and byte-range (`fcntl` `F_GETLK` / `F_SETLK` with conflict detection and range splitting/merging) advisory locks keyed by `(BranchId, InodeId)` across `Managed`, `Overlay`, and `Passthrough` (plus `Linux FUSE` `flock`/`getlk`/`setlk`).
     - Locks MUST release automatically on `Handle` close (`Drop`/explicit close), session revocation, and `BranchEpoch` increment (`Rollback`, `INV-029`). Non-blocking conflicts return `FsError::WouldBlock` (`EAGAIN`/`EWOULDBLOCK`).
   - **`FS-015` Bounded `mmap`:**
     - Validate `mmap` (`MAP_SHARED` and `MAP_PRIVATE`) semantics under `Linux FUSE` `Balanced` and `Exclusive` coherence modes (`ADR-0011`).
     - Under `Strict Coherence` (`FOPEN_DIRECT_IO`), probe kernel `FUSE_DIRECT_IO_ALLOW_MMAP` support honestly (`INV-025`): enable only when supported and safe, or return explicit `CapabilityUnsupported` / `ENODEV` without fabricating unsafe host page-cache mappings over Managed CoW extents.

4. **IO Throttling (`SEC-008`) & Fast Path Latency Gate:**
   - Implement `IoThrottle` in `fs-core` as a lock-free atomic token bucket (`AtomicU64` + coarse monotonic clock) configured per `Workspace` (and optional `StoragePool` ceiling) for read/write/total IOPS, byte bandwidth (bytes/sec), and burst limits.
   - **Zero-Lock Fast Bypass:** When throttling is unconfigured for both pool and workspace, `HandleFastPath` MUST take a single relaxed/acquire atomic-load bypass with zero heap allocations and zero mutex acquisitions.
   - **Dual-Mode Over-Limit Behavior:**
     - Synchronous `HandleFastPath` and synchronous provider operations default to non-blocking `Reject` (`FsError::RateLimited` mapped to `libc::EAGAIN` / HTTP `429`), never sleeping inside sync fast paths.
     - Async protocol handlers (`fs-server` `HTTP` / `MCP`) support an optional bounded `Throttle` mode with an explicit `deadline`, awaiting token replenishment up to `deadline` before returning `FsError::RateLimited`.
   - **Fast Path Latency Gate (`BENCHMARK` §5):** Under reproducible release-profile benchmarks (`N >= 3` runs, `P50` and `P99` reported), synchronous `HandleFastPath` `read_at`/`write_at` latency MUST degrade by `<= 3%` when throttling is disabled and `<= 5%` when throttling is enabled and operating within quota, relative to the pre-Stage-4 baseline.

5. **Stage 4 Exit Gate (`TOCTOU` / Symlink Fuzz, POSIX Extended Conformance, Fast Path Benchmark):**
   - Pass all Stage 4 conformance, adversarial fuzzing, and benchmark suites natively on **Windows** and inside **WSL2 `archlinux` Linux** (including real `Linux FUSE` mounts), alongside full regression passes for Stage 1–3 suites.

## Solution

Stage 4 extends `fs-core` with trait/error contracts, lock-free `IoThrottle`, `AdvisoryLockManager`, `nlink`/xattr/sparse layout support, and unique-inode `DualTrackQuota` accounting while keeping all OS-specific syscalls isolated inside `crates/fs-platform` (`PassthroughProvider` + `Linux FUSE`) and wiring `.pfs` + daemon/CLI surfaces cleanly above `HoopaCore`.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| `CorePosixAndThrottleSeams` | `fs-core` (`provider`, `io`, `isolation`, `error`, `types`) → `fs-storage`, `fs-platform`, `fs-server` | Additive `FilesystemProvider` methods (`link`, `punch_hole`, `lseek_hole`, `*xattr`, `flock`, `posix_lock`), `InodeMeta.xattrs`, `ContainmentLevel`, `FsError::{RateLimited, WouldBlock, TooManyLinks}` | Unified core traits, lock-free `IoThrottle`, `AdvisoryLockManager`, and zero-OS-dependency capability declarations (`ADR-0001`, `INV-025`) |
| `HardlinkAndInv007Engine` | `ManagedProvider` / `OverlayProvider` / `DualTrackQuota` / `ScrubEngine` → `MetadataStore` (`fs-storage`) | Atomic `MutationPlan` checks/ops, `Metadata Copy-up` with `Stable Overlay Inode`, unique-inode quota tracking | True `FS-009` hardlinks, `INV-007` integrity verification (`nlink == live_dentry_count`) across all 5 stores, and `INV-008` open-unlinked safety |
| `SparseAndXattrLayoutEngine` | `FileLayoutEngine` / `ManagedProvider` / `OverlayProvider` → `MetadataStore` & `BlobStore` | Byte-range hole masks, `SEEK_DATA`/`SEEK_HOLE`, bounded xattr maps, `Exclusive Write Budget` updates | Sparse hole-punching (`FS-012`), non-hole `blocks` accounting, and bounded xattr persistence/copy-up (`FS-013`) |
| `PassthroughPlatformAdapter` | `fs-platform::passthrough` → `fs-core::FilesystemProvider` | Validated host root path, `StrictKernelContainment` vs `BestEffort`, `CapabilityRegistry`, `IoThrottle` | Linux `openat2(RESOLVE_BENEATH \| RESOLVE_NO_MAGICLINKS)` + `*at` provider; Windows/macOS verified root-handle provider with honest `ContainmentLevel` |
| `PortableImageHardlinkXattrCodec` | `fs-image::{format, export, restore, lazy_mount}` → `.pfs` & `HoopaCore` | Backward-compatible `#[serde(default)]` / `compat_features` metadata fields, `PortabilityProfile` | Lossless hardlink topology (`INV-007`, `INV-014`) and xattr roundtrips across export, restore, and `Lazy Mount` |
| `LinuxFusePosixAdapter` | `fs-platform::fuse::linux` → `FilesystemProvider` + `fuser` | Kernel `fuser::Filesystem` callbacks (`link`, `fallocate`, `lseek`, `*xattr`, `flock`, `getlk`, `setlk`, `mmap`) | Complete Linux FUSE POSIX extension dispatch, errno mapping (`EAGAIN`, `EMLINK`, `ENOTSUP`, `ESTALE`), and `mmap` coherence capability probing |
| `DaemonAndCliStage4Surface` | `fs-server` (`WorkspaceRegistry`, `HTTP`, `MCP`, `FuseMountManager`) & `fs-cli` → `PassthroughProvider` + `IoThrottle` | `Overlay` / `Managed` / `Passthrough` workspace creation requests, throttle policies, async `Throttle(deadline)` | Unified multi-protocol `Passthrough` exposure, hardlink/xattr/sparse/throttle controls, and bounded async rate-limit shaping |

## End-to-End Tests

### `PassthroughProvider` TOCTOU & Symlink Escape Defense (`INV-011`, `INV-012`, `INV-025`)
- **Given:** A `PassthroughProvider` anchored at a sandboxed host root directory alongside external sibling files/directories outside the root, mounted in `WorkspaceRegistry` and `Linux FUSE` (WSL2) as well as tested natively on Windows.
- **When:** Concurrent fuzz threads race `rename` and `symlink` swaps across subdirectories while client workers issue `open`, `lookup`, `link`, `unlink`, `readlink`, and `mkdir` targeting `../`, absolute symlinks, multi-hop symlinks pointing outside root, `/proc/self/fd` magiclinks (Linux), and reparse junctions pointing outside root (Windows).
- **Then:** Every escape attempt fails closed with `NamespaceEscape` / `PermissionDenied` (`EXDEV` / `ELOOP` / `EACCES`), zero host files outside the root directory are ever read, mutated, or linked, and non-Linux hosts reject `StrictKernelContainment` policy requests with `CapabilityUnsupported` (`INV-025`).

### `Hardlink` (`FS-009`), `INV-007`, Unique-Inode Quota & `.pfs` Roundtrip (`INV-007`, `INV-008`, `INV-014`)
- **Given:** `Managed`, `FrozenLowerOverlay` (over `SnapshotLower` and `PortableImageLower`), and `Passthrough` workspaces configured with `DualTrackQuota` and `ScrubEngine`.
- **When:** Creating multi-linked files (`nlink = 3`), hardlinking a lower-only overlay file (verifying `Stable Overlay Inode` preservation), hardlinking directories (expecting `EPERM`), unlinking while an open handle remains active in the same `BranchEpoch` (`INV-008`), exporting to `.pfs`, and restoring into a fresh `StoragePool`.
- **Then:** `DualTrackQuota` charges logical bytes, inodes, and exclusive write bytes exactly once per unique inode (releasing only after final `nlink == 0` close), `MetadataStore::verify_integrity()` and `ScrubEngine` pass `INV-007` across all 5 metadata stores, and the `.pfs` restore reproduces identical `nlink > 1` inode sharing (`INV-014`).

### POSIX Extensions (`FS-012`, `FS-013`, `FS-014`, `FS-015`) & `BranchEpoch` Lock Release (`INV-029`)
- **Given:** `Managed`, `Overlay`, and `Passthrough` workspaces mounted via `HoopaCore` and WSL2 `Linux FUSE` (`Balanced` and `StrictCoherence` modes).
- **When:** Clients write a sparse file, execute `punch_hole` and query `SEEK_DATA`/`SEEK_HOLE`; set/list/remove `user.*` and `system.posix_acl_*` xattrs (plus oversized xattr rejection); acquire conflicting `flock` and overlapping `fcntl` byte-range locks across two sessions, then trigger `Branch` `Rollback` (`INV-029`); and exercise `mmap` under `Balanced` vs `StrictCoherence`.
- **Then:** Punched holes read back as zero bytes and reclaim exclusive write budget/blocks; xattrs persist across Overlay copy-up and `.pfs` roundtrips; conflicting non-blocking advisory locks return `WouldBlock`/`EAGAIN` and automatically release on handle close or `BranchEpoch` rollback (`ESTALE`); and `mmap` behaves according to probed `FUSE` coherence capabilities (`INV-025`).

### `SEC-008` `IoThrottle` Enforcement & Fast Path Latency Gate (`INV-021`, `BENCHMARK` §5)
- **Given:** Workspaces configured with (a) no throttle, (b) `Reject` IOPS/bandwidth/burst limits, and (c) `fs-server` async `Throttle(deadline)` limits, tested via `HandleFastPath` (`read_at`/`write_at`) and `HTTP`/`MCP`.
- **When:** Running burst and sustained IO loads above and below limits, plus executing a controlled `N >= 3` `HandleFastPath` microbenchmark comparing pre-Stage-4 baseline vs throttle-disabled and throttle-enabled-under-quota runs.
- **Then:** Over-limit sync calls return `RateLimited` (`EAGAIN` / `429`) immediately without blocking; async bounded `Throttle(deadline)` smooths short bursts and returns `RateLimited` past deadline; and Fast Path `P50`/`P99` latency regression stays `<= 3%` (disabled) and `<= 5%` (enabled under quota).

### Multi-Protocol `Passthrough` & POSIX Coherence (`MCP`, `HTTP`, `CLI`, `Linux FUSE`)
- **Given:** `fs-server` running a `Passthrough` workspace alongside `Managed` and `Overlay` workspaces behind `CapabilityToken` auth.
- **When:** `fs-cli`, `MCP`, `HTTP`, and WSL2 `Linux FUSE` clients concurrently create hardlinks, read/write sparse files, mutate xattrs, and verify `Snapshot` on `Passthrough` fails with `ENOTSUP`.
- **Then:** All protocols observe consistent state (`INV-013`), respect `CapabilityRegistry` revocation (`INV-021`) and `IoThrottle` (`SEC-008`), and reject unsupported versioning operations cleanly (`INV-025`).

## Decisions

- **Choice:** Implement `PassthroughProvider` in `crates/fs-platform` with Linux `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` (fail-closed if absent) and honest `ContainmentLevel::BestEffortHandleVerified` on Windows/macOS, exposed across `WorkspaceRegistry`, `CLI`, `MCP`, `HTTP`, and `Linux FUSE`.
  - **Reason/source:** Settled Stage 4 decision; [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md), `CONSTITUTION.md` Articles 1 & 3.
- **Choice:** Deliver `FS-009` (`Hardlink`) + `INV-007` across `Managed`, `Overlay` (with `Metadata Copy-up` + `Stable Overlay Inode`), `Passthrough`, `Linux FUSE`, unique-inode `DualTrackQuota`, all 5 `MetadataStore` integrity checks / `ScrubEngine`, and backward-compatible `.pfs` (`fs-image`).
  - **Reason/source:** Settled Stage 4 decision; [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md), [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md).
- **Choice:** Include bounded `FS-012` (Sparse File), `FS-013` (Xattr storage + `system.posix_acl_*` passthrough without ACL enforcement), `FS-014` (Advisory Lock with `BranchEpoch` release), and `FS-015` (bounded FUSE `Balanced`/`Exclusive` `mmap` validation + `Strict Coherence` capability probe).
  - **Reason/source:** Settled Stage 4 decision; [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md).
- **Choice:** Implement `IoThrottle` (`SEC-008`) as a lock-free atomic token bucket with zero-lock fast bypass, sync `Reject` default, async bounded `Throttle(deadline)`, and `<= 3%` (disabled) / `<= 5%` (enabled under-quota) `P50`/`P99` Fast Path regression gates.
  - **Reason/source:** Settled Stage 4 decision; [ADR-0005](../adr/0005-dual-track-quota-and-agent-primitives.md), [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md), `BENCHMARK` §5.
- **Choice (Explicit Low-Risk Assumptions):**
  - Default Xattr bounds (configurable): max key length `255` bytes, max value size `64 KiB`, max `64` attributes per inode.
  - `.pfs` hardlink/xattr preservation uses additive `#[serde(default)]` metadata fields and `compat_features` so existing Stage 3 `.pfs` v1 images continue to mount and restore cleanly.

## Test Plan

- **TOCTOU & Symlink Fuzzing (`tests/stage4_exit_gate/` + `crates/fs-platform`):** Multi-threaded adversarial fuzz harness racing concurrent directory `rename`, symlink target swaps, `/proc/self/fd` magiclinks (Linux), Windows NTFS junctions/reparse points, `..` traversal, and long multi-hop symlink chains across `PassthroughProvider` and `Linux FUSE` (WSL2 `archlinux`).
- **POSIX Extended Conformance (`tests/conformance/` + `crates/fs-storage` + `crates/fs-image`):** Automated test matrix verifying `FS-009` (`INV-007` across all 5 metadata stores + `Overlay` + `Passthrough` + `.pfs` roundtrip), `FS-012` (`punch_hole`, `SEEK_DATA`/`SEEK_HOLE`, `blocks` / `Exclusive Write Budget`), `FS-013` (xattr CRUD, bounds, `Overlay` copy-up, `.pfs`), `FS-014` (`flock` / `fcntl` byte-range split/merge/conflict/close/epoch-rollback), and `FS-015` (WSL2 `Linux FUSE` `Balanced`/`Exclusive`/`StrictCoherence` `mmap` capability verification).
- **Fast Path Latency Benchmark (`BENCHMARK` §1 & §5):** Controlled `--release` benchmark (`N >= 3`, warm-cache, pinned iteration counts, reporting CPU/OS/commit, `P50`, `P95`, `P99` and variance) comparing pre-Stage-4 `HandleFastPath` `read_at`/`write_at` latency against (1) throttle disabled (`<= 3%` regression) and (2) throttle enabled within quota (`<= 5%` regression), plus correctness under over-limit bursts (`Reject` and async `Throttle(deadline)`).

## Out of Scope

- Full POSIX ACL permission evaluation/enforcement engine (`FS-013` only stores/passes through `system.posix_acl_*` attributes).
- `FUSE_PASSTHROUGH` backing-fd kernel bypass optimization (reserved hook remains Phase 5).
- Live / mutable-lower `OverlayProvider` (remains post-Stage-4).
- Special device nodes and FIFOs (`FS-016`, P2).
- Cross-device sync, three-way branch merge, S3/OpenDAL remote backends, full Live/Portable Image encryption, and macOS/Windows native FUSE/WinFsp mounts (Stages 5–6).

## Future Evolution

- **Full POSIX ACL Evaluation:** Can layer directly onto the `system.posix_acl_*` xattrs stored by `FS-013` and `CapabilityRegistry` when multi-user Unix UID/GID enforcement is introduced.
- **`FUSE_PASSTHROUGH` (Phase 5):** Can reuse the verified root-fd / immutable-blob fd plumbing established by `PassthroughProvider` (`FS-Platform`) to accelerate read-only lower/blob `fuser` backing reads on Linux 6.9+.
- **Native macOS / Windows Mounts (Phase 4):** `PassthroughProvider` and `AdvisoryLockManager` / `Xattr` contracts in `fs-core` can attach directly to `macFUSE` and `WinFsp` adapters without altering core provider traits.
