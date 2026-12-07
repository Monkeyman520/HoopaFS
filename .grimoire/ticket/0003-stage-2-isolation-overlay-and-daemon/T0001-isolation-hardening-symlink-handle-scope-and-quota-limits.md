# Isolation Hardening, Symlink Containment, Handle Scope, and Per-Workspace Quota Limits

**Ticket ID:** T0001
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Close Stage 1 isolation gaps in `crates/fs-core`—multi-hop symlink resolution/target containment (`INV-012`), strict handle-to-`(WorkspaceId, SessionId)` ownership checks (`INV-011`, `INV-021`), and per-workspace + pool concurrency throttling (`SEC-007`, `SEC-009`)—and introduce the unified `FilesystemProvider` trait so `ManagedProvider` and `OverlayProvider` expose an identical contract.

## Affected Surfaces

- `crates/fs-core/src/isolation/namespace.rs` — full iterative/bounded (40-hop) symlink chain resolution for chained relative/absolute symlinks and symlink-target creation validation (`INV-012`).
- `crates/fs-core/src/io/handle.rs` — `(WorkspaceId, SessionId)` ownership verification on `HandleFastPath` (`read_at`, `write_at`, `read_into`, `readv`, `writev`, `flush`, `close`) and `ManagedProvider` handle operations.
- `crates/fs-core/src/isolation/quota.rs` — per-workspace `max_concurrent_ops` enforcement alongside pool-wide `max_concurrent_ops`, `max_dirty_bytes`, `Workspace Logical Quota`, and `Exclusive Write Budget`.
- `crates/fs-core/src/provider/mod.rs` & `crates/fs-core/src/provider/managed.rs` — unified `FilesystemProvider` trait (or object-safe provider contract) implemented by `ManagedProvider`.

## Approach

- Refactor `Namespace::resolve_inode` to maintain a stack of visited directory inodes across multi-hop relative/absolute symlink rewrites up to 40 hops instead of failing on chained relative symlinks (`"nested relative symlink chain too deep"`), ensuring `..` never pops below `self.root_inode`.
- Add symlink target validation when creating symlinks under `Namespace` / `PortabilityProfile` so escaping or invalid targets are caught or flagged consistently with `INV-012` / `INV-018`.
- Update `HandleFastPath` and `ManagedProvider` to take/verify `(WorkspaceId, SessionId)` ownership against `OpenHandle`, rejecting cross-workspace or cross-session handle access with `PermissionDenied` before checking `BranchEpoch` (`ESTALE`) or issuing IO.
- Extend `DualTrackQuota` to track `in_flight_ops` per `WorkspaceId` (checking `QuotaConfig.max_concurrent_ops`) in addition to the global pool `max_concurrent_ops`, releasing both counts atomically in `OpPermitGuard::drop`.
- Define `FilesystemProvider` covering L1/L2/L4-adjacent provider operations (`lookup`, `stat`, `lstat`, `readdir`, `open`, `create`, `mkdir`, `unlink`, `rmdir`, `rename`, `symlink`, `setattr`, `apply_batch`, `fast_path`) without changing `ManagedProvider` observable behavior.

## Dependencies and Coordination

- **Blocked by:** none.
- **Blocks:** `T0002` (`OverlayProvider` implements `FilesystemProvider` and consumes hardened isolation), `T0004` (`fs-server` binds `FilesystemProvider` and per-workspace quotas).
- **Coordination risks:** Shared `crates/fs-core` modules; run before `T0002` edits `crates/fs-core/src/provider/`.

## Acceptance

- [x] Multi-hop relative and absolute symlink chains up to 40 hops resolve cleanly within `Namespace.root_inode`, while any `..`/symlink escape beyond root fails with `NamespaceEscape` (`INV-012`) and loops (>40 hops) fail deterministically.
- [x] Cross-workspace or cross-session `HandleId` access on `HandleFastPath` (`read_at`, `write_at`, `read_into`, `readv`, `writev`, `flush`, `close`) fails with `PermissionDenied` (`INV-011`, `INV-021`).
- [x] `DualTrackQuota` enforces per-workspace `max_concurrent_ops`, pool-wide `max_concurrent_ops`, `max_dirty_bytes`, `Workspace Logical Quota`, and `Exclusive Write Budget` under concurrent contention without starving other healthy workspaces (`SEC-007`, `SEC-009`).
- [x] `ManagedProvider` implements `FilesystemProvider` and all existing Stage 1 `cargo test` suites continue to pass.

## Out of Scope

- `FrozenLower` / `OverlayProvider` implementation (`T0002`) and `SEC-008` IOPS/bandwidth quotas (Stage 2.5 / P1).
