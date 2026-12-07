# `PassthroughProvider` (`openat2` on Linux & Verified Root Handle on Windows/macOS)

**Ticket ID:** T0004
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Implement `PassthroughProvider` in `crates/fs-platform` realizing `fs-core::FilesystemProvider` over a controlled host OS directory root, with Linux `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` atomic containment, Windows/macOS verified root-handle containment, honest `ContainmentLevel` capability reporting (`INV-025`), unified `CapabilityRegistry`/`DualTrackQuota`/`IoThrottle` enforcement (`INV-021`), and explicit `ENOTSUP` on unsupported versioning operations.

## Affected Surfaces

- `crates/fs-platform/src/lib.rs` & `crates/fs-platform/Cargo.toml` — export `passthrough` module (`PassthroughProvider`, `PassthroughConfig`, `ContainmentPolicy`); keep `fs-core` free of OS syscall crates (`ADR-0001`).
- `crates/fs-platform/src/passthrough/mod.rs` — provider core, `PassthroughConfig` (`root_path`, `containment_policy: StrictKernelContainment | BestEffort`), handle registry mapping `HandleId` to open `std::fs::File` + `OpenFlags` + `CapabilitySet` + `WorkspaceId`/`SessionId`, `IoThrottle` (`Reject` mode) + `DualTrackQuota` permit checks, `AdvisoryLockManager` integration, and `FilesystemProvider` trait impl.
- `crates/fs-platform/src/passthrough/linux.rs` — `#[cfg(target_os = "linux")]` `openat2` (`RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS`) + `dirfd`-anchored `*at` syscalls (`fstatat`, `mkdirat`, `unlinkat`, `renameat2`, `symlinkat`, `readlinkat`, `linkat`, `fallocate`, `lseek(SEEK_DATA|SEEK_HOLE)`, `fgetxattr`/`fsetxattr`/`flistxattr`/`fremovexattr`, `flock`/`fcntl`); fail-closed capability probe returning `CapabilityUnsupported` if `openat2` is unavailable (`ENOSYS`).
- `crates/fs-platform/src/passthrough/windows.rs` & `macos.rs` — controlled root-handle verification (`CreateFileW` root handle + reparse-point checks + `GetFinalPathNameByHandleW` prefix checks on Windows; `openat(O_NOFOLLOW)` + `fcntl(F_GETPATH)` on macOS), declaring `ContainmentLevel::BestEffortHandleVerified` and rejecting `StrictKernelContainment` policies with `CapabilityUnsupported` (`INV-025`).

## Approach

- Open and hold the host root directory descriptor/handle at `PassthroughProvider::open()` time (never resolving relative to current working directory on each operation).
- On Linux, pass relative paths through `openat2` with `RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS` (and `O_NOFOLLOW` where appropriate for `lstat`/`symlink` targets) so concurrent directory renames or magiclinks (`/proc/self/fd`) cannot escape the root fd.
- On every handle operation (`read_at`, `write_at`, `readv`, `writev`, `fsync`, `truncate`), validate `(WorkspaceId, SessionId)` ownership, `CapabilityRegistry` revocation, `DualTrackQuota` concurrency permit, and `IoThrottle` (`INV-021`).
- Return `FsError::NotSupported` (`ENOTSUP`) cleanly for unsupported versioning/checkpoint operations and fail closed on cross-device hardlinks/renames (`EXDEV` -> `InvalidArgument` / `NamespaceEscape`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`FilesystemProvider` POSIX extension methods, `ContainmentLevel`, `IoThrottle`, `AdvisoryLockManager`).
- **Blocks:** `T0006`.
- **Coordination risks:** None with `T0002`/`T0003` (lives inside `crates/fs-platform`).

## Acceptance

- [x] On Linux (WSL2 `archlinux`), `PassthroughProvider` anchors all operations via `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)`, declares `ContainmentLevel::KernelAtomicOpenat2`, and fails closed if `openat2` is unsupported (`INV-025`).
- [x] On Windows, `PassthroughProvider` declares `ContainmentLevel::BestEffortHandleVerified`, rejects `StrictKernelContainment` with `CapabilityUnsupported`, and blocks `..`, absolute paths, and external reparse-point/junction escapes (`INV-012`, `INV-025`).
- [x] Full POSIX operations (`FS-001`..`011`, `FS-009` `link`, `FS-012` sparse `fallocate`/`SEEK_DATA`/`SEEK_HOLE`, `FS-013` xattr, `FS-014` `flock`/`fcntl`) work over `PassthroughProvider` while respecting `CapabilityRegistry` revocation and `IoThrottle` (`INV-021`).
- [x] `fs-core` remains 100% free of OS syscall crates (`ADR-0001`).

## Out of Scope

- `FUSE_PASSTHROUGH` kernel fd acceleration (Phase 5).
- `Snapshot`, `Branch`, and `Rollback` over host passthrough directories (explicit `ENOTSUP`).
