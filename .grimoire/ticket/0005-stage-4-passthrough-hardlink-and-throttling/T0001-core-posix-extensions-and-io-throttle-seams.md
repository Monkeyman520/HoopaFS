# Core POSIX Extension Seams, `AdvisoryLockManager`, and Lock-Free `IoThrottle` (`SEC-008`)

**Ticket ID:** T0001
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Establish all `fs-core` additive contracts required for Stage 4 without introducing any OS syscall, `Tokio`, or protocol dependencies (`ADR-0001`): `FilesystemProvider` POSIX extension methods (`link*`, `punch_hole`/`fallocate`, `lseek_hole`, `*xattr`, `flock`, `posix_lock`), `InodeMeta.xattrs`, `ContainmentLevel`, `FsError::{RateLimited, WouldBlock, TooManyLinks}`, `AdvisoryLockManager` (`FS-014`) wired to handle close and `BranchEpoch` rollback (`INV-029`), and lock-free atomic token-bucket `IoThrottle` (`SEC-008`) wired into `HandleFastPath` (`INV-021`).

## Affected Surfaces

- `crates/fs-core/src/error.rs` — add `RateLimited(String)`, `WouldBlock(String)`, and `TooManyLinks`.
- `crates/fs-core/src/types.rs` — add `#[serde(default)] pub xattrs: BTreeMap<String, Vec<u8>>` (or bounded map) and `blocks`/non-hole size helpers on `InodeMeta`/`FileStat`; add `ContainmentLevel` (`KernelAtomicOpenat2`, `BestEffortHandleVerified`, `None`), `XattrLimits` (default: 255B key, 64 KiB value, 64 attrs/inode), `XattrSetFlags`, `SeekWhence` (`Data`, `Hole`), `AdvisoryLockKind` (`Shared`, `Exclusive`, `Unlock`), `PosixLockRange`, and `ThrottleConfig` / `ThrottleMode` (`Reject` vs `BoundedThrottle(Duration)`).
- `crates/fs-core/src/profile.rs` — extend `BackendCapabilities` / provider capability reporting with `containment_level: ContainmentLevel`, `supports_hardlink`, `supports_sparse`, `supports_xattr`, `supports_advisory_locks`, and `supports_mmap_under_strict_coherence` (`INV-025`).
- `crates/fs-core/src/isolation/throttle.rs` & `crates/fs-core/src/isolation/mod.rs` — implement lock-free atomic token-bucket `IoThrottle` (`AtomicU64` + coarse monotonic clock) per `WorkspaceId` + optional `StoragePool` ceiling with read/write/total IOPS, bandwidth, burst limits, and single-atomic-load zero-lock bypass when unconfigured.
- `crates/fs-core/src/provider/advisory_lock.rs` & `crates/fs-core/src/provider/mod.rs` — implement `AdvisoryLockManager` (`flock` + `fcntl` byte-range lock table keyed by `(BranchId, InodeId)` with owner/handle/range split-merge and conflict resolution); extend `FilesystemProvider` trait with Stage 4 POSIX extension methods.
- `crates/fs-core/src/io/handle.rs` & `crates/fs-core/src/version/mod.rs` — enforce `IoThrottle` (`Reject` mode) inside `HandleFastPath::read_at`/`readv`/`write_at`/`writev` alongside `BranchEpoch`, `CapabilityRegistry`, and `DualTrackQuota` (`INV-021`); release advisory locks automatically on handle close and `VersionEngine::rollback` (`INV-029`).

## Approach

- Keep all new `InodeMeta` / `FileStat` / `BackendCapabilities` fields `#[serde(default)]` so existing serialized Route D WAL/checkpoints, Route C `redb` tables, and Live Images remain backward-compatible.
- Implement `IoThrottle`'s hot check path with an atomic flag (`has_active_limits: AtomicBool` or packed state) so disabled workspaces execute a single atomic load with zero mutexes and zero heap allocations; when enabled, update read/write/total IOPS and byte token buckets via CAS loops.
- Wire `AdvisoryLockManager` into `HandleRegistry` close cleanup and `VersionEngine` rollback hooks (`InvalidationHook` / direct callback) so stale handles never leak advisory locks after close or `ESTALE` epoch bump.

## Dependencies and Coordination

- **Blocked by:** none.
- **Blocks:** `T0002`, `T0003`, `T0004` (all consume the updated `fs-core` traits, types, `IoThrottle`, and `AdvisoryLockManager`).
- **Coordination risks:** Touches shared `fs-core` contracts; keep method signatures cohesive and complete before starting parallel `T0002`–`T0004` work.

## Acceptance

- [x] `cargo check --workspace` passes with zero reverse dependencies from `fs-core` onto `fs-platform`, `fs-storage`, `fs-image`, or `Tokio` (`ADR-0001`).
- [x] Unit tests verify `IoThrottle` read/write/total IOPS, byte bandwidth, burst replenishment, zero-lock fast bypass, and `HandleFastPath` `FsError::RateLimited` enforcement (`INV-021`).
- [x] Unit tests verify `AdvisoryLockManager` `flock` and `fcntl` byte-range conflict detection, non-blocking `WouldBlock`, range splitting/merging, release on handle close, and automatic release on `BranchEpoch` rollback (`INV-029`).
- [x] Unit tests verify `InodeMeta` / `BackendCapabilities` serialization backward compatibility with pre-Stage-4 records.

## Out of Scope

- Concrete `ManagedProvider` / `OverlayProvider` hardlink, sparse, and xattr implementations (`T0002`, `T0003`).
- Concrete OS-level `PassthroughProvider` (`T0004`) and `Linux FUSE` callbacks (`T0006`).
