# Wave 2.2: Linux FUSE Adapter (`fuser`), Coherence Modes, and Rollback `ESTALE`

**Ticket ID:** T0006
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Complete Wave 2.2 of Stage 2B by implementing the production Linux FUSE adapter in `crates/fs-platform::fuse` using frozen `fuser 0.19+` (`ADR-0011`, default **`Strict Coherence`**), bridging `VersionEngine::InvalidationHook` to active `fuser::Notifier` cache invalidation and `libc::ESTALE` (`INV-029`), reserving the P1/P2 `FUSE_PASSTHROUGH` extension hook, and adding dynamic FUSE mount management in `crates/fs-server`.

## Affected Surfaces

- `crates/fs-platform/Cargo.toml` — add Linux-gated `fuser = { version = "0.19", features = ["libfuse3"] }` and `libc` under `[target.'cfg(target_os = "linux")'.dependencies]`.
- `crates/fs-platform/src/fuse/mod.rs`, `adapter.rs`, `coherence.rs`, `stub.rs` (new) & `crates/fs-platform/src/lib.rs` — `FuserMount`, `FuseCoherenceMode` (`StrictCoherence` default, `Balanced`, `ExclusiveMount`), full POSIX FUSE `Filesystem` implementation over `Arc<dyn FilesystemProvider>` + `HandleFastPath`, `InvalidationHook` -> `fuser::Notifier` bridge, reserved `FusePassthroughHook` trait/option, and non-Linux `ENOTSUP` stub.
- `crates/fs-server/src/fuse_mgr.rs` (new) & `crates/fs-server/src/lib.rs` — daemon mount/unmount lifecycle manager binding FUSE sessions to `WorkspaceRegistry` and `HoopaCore` `VersionEngine`.

## Approach

- Implement `fuser::Filesystem` synchronously in `crates/fs-platform::fuse` (avoiding Tokio runtime coupling inside `fs-core`, `ADR-0011`, `CONSTITUTION.md` Article 1 §2 & §5), backing all POSIX operations (`lookup`, `getattr`, `setattr`, `readdir`, `open`, `create`, `mkdir`, `unlink`, `rmdir`, `rename`, `symlink`, `readlink`, `read`, `write`, `flush`, `fsync`, `fsyncdir`, `release`) with `FilesystemProvider` + `HandleFastPath` + `DirtyBufferManager`.
- Enforce P0 POSIX honesty: `link()` returns `libc::ENOTSUP` (`FS-009` deferred to P1, `nlink = 1`), `mknod`/special devices return `libc::ENOTSUP`, and `Namespace`/`Capability`/`DualTrackQuota` apply identically to FUSE callers (`INV-011`, `INV-012`, `INV-021`).
- Implement `FuseCoherenceMode` per `ADR-0011`:
  - **`StrictCoherence` (default):** `FOPEN_DIRECT_IO` + `entry_ttl = 0` + `attr_ttl = 0`, ensuring immediate bidirectional visibility with `SDK`/`MCP`/`HTTP` (`INV-013`).
  - **`Balanced` (opt-in):** `250 ms` TTL + kernel page cache, relying on active invalidation on mutations/rollback.
  - **`ExclusiveMount` (opt-in):** `60 s` TTL for exclusive FUSE writer profiles.
- Wire `VersionEngine::register_invalidation_hook` to a `fuser::Notifier` adapter: on `Branch` `Rollback`, invoke `inval_inode` / `inval_entry` / `inc_epoch` for touched/open inodes and map `FsError::StaleEpoch` on open FUSE file handles directly to `libc::ESTALE` (`INV-029`).
- Reserve an opt-in read-only `FusePassthroughHook` / config field (returning `ENOTSUP` or disabled in P0) for Stage 5 P1/P2 `FUSE_PASSTHROUGH`.

## Dependencies and Coordination

- **Blocked by:** `T0002` (`OverlayProvider` & `FilesystemProvider` views), `T0003` (`crates/fs-platform` scaffold), `T0005` (Wave 2 requires `MCP Server` before `Linux FUSE`).
- **Blocks:** `T0007` (Wave 2 requires `Linux FUSE` before `HTTP API` and control-plane FUSE mount routes), `T0008` (Stage 2 exit gate).
- **Coordination risks:** Shares `crates/fs-platform/Cargo.toml` + `src/lib.rs` with `T0003`, and `crates/fs-server/src/lib.rs` with `T0005`/`T0007`.

## Acceptance

- [x] On Windows/non-Linux, `crates/fs-platform` builds cleanly and `mount_fuse` returns `CapabilityUnsupported` (`ENOTSUP`).
- [x] In WSL2 `archlinux` (`/dev/fuse` + `libfuse3`), mounting both `Managed` and `FrozenLowerOverlay` workspaces via `fuser` passes full POSIX file/dir/symlink/rename/flush/fsync tests and returns `ENOTSUP` on `link()`.
- [x] Under default `StrictCoherence`, writes made via `MCP` or `HandleFastPath` are immediately visible on already-open FUSE file descriptors and vice versa (`INV-013`).
- [x] On `Branch` `Rollback` (under both `StrictCoherence` and `Balanced` modes), `InvalidationHook` triggers active `fuser::Notifier` invalidation and stale open FUSE file descriptors return `libc::ESTALE` while fresh opens observe rolled-back state (`INV-029`).

## Out of Scope

- Active kernel `FUSE_PASSTHROUGH` implementation (hook reserved only, P1/P2), `macFUSE`/`WinFsp` (`Stage 4`), and `Passthrough Provider` (`Stage 2.5`).
