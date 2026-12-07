# Stage 4 Passthrough Provider, Hardlink/POSIX Extensions, and IO Throttling Contracts

**Status:** Completed
**Date:** 2026-12-07

## Context

[ADR-0002](./0002-p0-scope-convergence-and-wave-delivery.md) deferred `PassthroughProvider`, `Hardlink` (`FS-009`), and `IOPS/bandwidth` quotas (`SEC-008`) from P0 to P1 / Phase 2.5 so the core `Managed` and `FrozenLowerOverlay` engines could harden first (Baseline v0.3 §4.1–4.2, §4.5, §17 Phase 2.5). With Stage 1–3 P0 complete (`SPEC-0001`–`0004`), Stage 4 promotes those deferred high-complexity capabilities alongside selected POSIX extensions (`FS-012` Sparse File, `FS-013` basic Xattr, `FS-014` Advisory Lock, and bounded `FS-015` FUSE `mmap` validation) while preserving `CONSTITUTION.md` boundaries:

- `fs-core` MUST NOT depend on OS syscall crates, `fuser`, `Tokio`, or protocol frameworks (`CONSTITUTION.md` Article 1 §2, [ADR-0001](./0001-core-architecture-and-module-boundaries.md)).
- Unsupported or degraded capabilities MUST fail closed or declare capability limits honestly (`INV-025`, `CONSTITUTION.md` Article 3 §1).
- Native fast data paths MUST NOT bypass authorization, `BranchEpoch`, quotas, or throttling (`INV-021`, `CONSTITUTION.md` Article 3 §2), while preserving fast-path latency (`BENCHMARK.md` §5).

## Decision

1. **Cross-Platform `PassthroughProvider` with Honest `ContainmentLevel` (`crates/fs-platform`):**
   - Implement `PassthroughProvider` in `crates/fs-platform` implementing `fs-core::FilesystemProvider`, keeping `fs-core` free of OS filesystem syscall dependencies ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)).
   - On **Linux**, anchor every path lookup and metadata/file operation on a held root directory `OwnedFd` using `openat2` (`RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS`) and `*at` syscalls; if the host kernel lacks `openat2`, fail closed with `CapabilityUnsupported` / `ENOTSUP` (`INV-025`).
   - On **Windows** and **macOS**, provide controlled root-handle verification (`CreateFileW` + reparse-point checks + `GetFinalPathNameByHandleW` on Windows; `openat(O_NOFOLLOW)` + `fcntl(F_GETPATH)` on macOS) and explicitly declare `ContainmentLevel::BestEffortHandleVerified` (versus Linux `ContainmentLevel::KernelAtomicOpenat2`) so callers requesting `StrictKernelContainment` fail closed (`CapabilityUnsupported`, `INV-025`).
   - Expose `PassthroughProvider` through `WorkspaceRegistry`, `fs-cli`, `MCP`, `HTTP`, and `Linux FUSE` under unified `CapabilityRegistry`, `DualTrackQuota` concurrency permits, and `IoThrottle`, returning explicit `FsError::NotSupported` (`ENOTSUP`) for unsupported versioning primitives (`Snapshot`, `Branch`, `Rollback`, `EphemeralTurnCheckpoint`).

2. **`Hardlink` (`FS-009`) and `INV-007` Activation End-to-End:**
   - Replace the P0 `nlink == 1` constraint and `link() -> ENOTSUP` stub across `ManagedProvider`, `OverlayProvider`, `PassthroughProvider`, and `Linux FUSE`.
   - In `OverlayProvider`, hardlinking a lower-only file performs `Metadata Copy-up` preserving `Stable Overlay Inode` identity before attaching additional upper dentries; directory hardlinks remain forbidden (`EPERM` / `IsADirectory`).
   - Enforce unique-inode accounting in `DualTrackQuota` so `link()` adds `0` logical bytes, `0` logical inodes, and `0` exclusive write bytes, releasing logical/exclusive bytes only when the final link is unlinked and the last open handle closes (`INV-008` within same `BranchEpoch`).
   - Activate true `INV-007` verification (`inode.nlink == live_dentry_count`, plus orphan/unlinked-handle invariants) in `MetadataStore::verify_integrity()` and `ScrubEngine` across all stores (`Memory`, `Route D`, `Route C`, `DualRegionContainer`, `RedbSingleFile`).
   - Extend `fs-image` (`.pfs`) backward-compatibly (via additive `#[serde(default)]` fields / `compat_features`) to preserve hardlink topology and xattrs across export, restore, and `Lazy Mount` (`INV-007`, `INV-014`).

3. **Bounded POSIX Extensions (`FS-012`, `FS-013`, `FS-014`, `FS-015`):**
   - `FS-012` **Sparse File:** Support `punch_hole` / `fallocate`, `SEEK_DATA` / `SEEK_HOLE`, and accurate non-hole `blocks` / `Exclusive Write Budget` accounting in `FileLayoutEngine` and `PassthroughProvider`.
   - `FS-013` **Basic Xattr:** Support `getxattr` / `setxattr` / `listxattr` / `removexattr` (bounded key length, value size, and per-inode count; `user.*` and `system.posix_acl_*` storage/passthrough) across `Managed`, `Overlay` (with copy-up preservation), `Passthrough`, `Linux FUSE`, and `.pfs`; full POSIX ACL permission evaluation remains deferred.
   - `FS-014` **POSIX Advisory Lock:** Introduce `AdvisoryLockManager` in `fs-core` supporting whole-file `flock` and byte-range `fcntl` (`F_GETLK`/`F_SETLK`) locks keyed by `(BranchId, InodeId)`, with automatic lock release on handle close and `BranchEpoch` rollback (`INV-029`).
   - `FS-015` **Bounded `mmap`:** Restrict Stage 4 `mmap` support to `Linux FUSE` `Balanced` and `Exclusive` coherence modes (`ADR-0011`), while probing kernel `FUSE_DIRECT_IO_ALLOW_MMAP` / `Strict Coherence` (`FOPEN_DIRECT_IO`) honestly (`INV-025`) rather than exposing unsafe host page-cache mappings over Managed CoW extents.

4. **Lock-Free Atomic Token-Bucket `IoThrottle` (`SEC-008`) & Fast Path Gate:**
   - Implement `IoThrottle` in `fs-core` using lock-free `AtomicU64` token buckets and coarse monotonic timestamps per `Workspace` (and optional `StoragePool` ceiling) for read/write/total IOPS, byte bandwidth, and burst capacity, with a single-atomic-load zero-lock bypass when unconfigured.
   - Apply dual-mode enforcement: synchronous `HandleFastPath` defaults to non-blocking `Reject` (`FsError::RateLimited` / `EAGAIN`) so sync paths never stall on sleeps; async `fs-server` surfaces may apply bounded `Throttle(deadline)` before returning `RateLimited`.
   - Enforce a hard performance exit gate (`BENCHMARK.md` §5): synchronous `HandleFastPath` `read_at`/`write_at` P50/P99 latency regression MUST remain `<= 3%` when throttling is disabled and `<= 5%` when throttling is enabled and under quota.

## Consequences

- Closes Phase 2.5 (`Passthrough`, `FS-009` + `INV-007`, `SEC-008`) and core P1 POSIX extensions (`FS-012`–`FS-015`) without violating `fs-core` crate isolation ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)) or P0 durability/epoch invariants ([ADR-0004](./0004-rollback-epoch-revocation-and-gc-safety.md)).
- Requires native verification on both Windows (`CreateFileW` reparse/handle containment + POSIX extensions) and WSL2 `archlinux` Linux (`openat2` TOCTOU/symlink fuzzing, real `Linux FUSE` `link`/`fallocate`/`lseek`/`*xattr`/`flock`/`mmap`, and Fast Path latency benchmarks).
- Explicitly keeps out of scope: full POSIX ACL authorization engine, `FUSE_PASSTHROUGH` backing-fd kernel bypass (Phase 5), live/mutable-lower Overlay, and special device nodes/FIFO (`FS-016`, P2).
