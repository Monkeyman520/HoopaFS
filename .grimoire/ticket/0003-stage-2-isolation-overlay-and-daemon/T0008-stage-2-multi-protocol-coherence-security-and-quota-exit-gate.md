# Stage 2 Exit Gate: Multi-Protocol Coherence, FUSE `ESTALE`, Overlay, Sandbox, and Quota Stress

**Ticket ID:** T0008
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Verify all Stage 2 exit criteria in automated integration, security, and stress suites (`tests/`): cross-protocol unified visibility (`INV-013`) across `SDK`, `MCP` (`stdio` & `Streamable HTTP`), `Linux FUSE` (`fuser`), and `HTTP`; active FUSE cache invalidation and `ESTALE` on `Rollback` (`INV-029`) in WSL2 `archlinux`; `FrozenLowerOverlay` (`Extent Copy-up`, `Whiteout`, `OpaqueDir`); dual-mode `LinuxSandbox` (`SEC-011`); security isolation (`INV-011`, `INV-012`, `INV-021`); and `DualTrackQuota` / concurrency / dirty-memory stress (`SEC-007`, `SEC-009`, `INV-028`), while verifying `fs-core` remains strictly decoupled from protocol/storage crates.

## Affected Surfaces

- `tests/` (new Stage 2 integration & exit-gate test modules) — cross-protocol `INV-013`, security/symlink/token revocation, `OverlayProvider` `Extent Copy-up` stress, and `DualTrackQuota` contention tests.
- `crates/fs-platform/tests/` & `tests/` (Linux-gated `cfg(target_os = "linux")` tests) — WSL2 `archlinux` kernel FUSE `Strict Coherence` / `Balanced` `ESTALE` rollback tests and `LinuxSandbox` (`Landlock` + `User/Mount NS`) confinement tests.

## Approach

- **Multi-Protocol `INV-013` Matrix:** Launch `DaemonState` sharing one authoritative `HoopaCore` across `SDK`/`HandleFastPath`, `MCP` (`stdio` and `Streamable HTTP`), `Linux FUSE` (`fuser` default `Strict Coherence`), and `HTTP` (`Axum`); execute concurrent interleaved reads, writes, `apply_batch` (`INV-030`), renames, and `watch_commits` across both `Managed` and `FrozenLowerOverlay` (`SnapshotLower` & `HostDirFrozenLower`) workspaces and assert instant bidirectional consistency with zero stale overwrites.
- **FUSE Active Invalidation & `ESTALE` (`INV-029`):** In WSL2 `archlinux`, hold open FUSE file descriptors (under both `StrictCoherence` and `Balanced` `250 ms` cached mode) and open `HandleFastPath` handles, trigger `Rollback` via `MCP` and `HTTP`, and assert every pre-rollback descriptor/handle returns `ESTALE` (`libc::ESTALE`) while fresh opens read the rolled-back content cleanly.
- **Security & Isolation Stress:** Test 40+ hop symlink loops, `..`/symlink root-escape attacks (`INV-012`), cross-workspace/cross-session `HandleId` forgery (`INV-011`, `INV-021`), mid-flight `CapabilityToken` revocation, and dual-mode `LinuxSandbox` (`Landlock` + `User/Mount NS` + negative `ENOTSUP` `INV-025`) in WSL2 `archlinux`.
- **Dual-Track Quota & Concurrency Stress:** Hammer `Workspace Logical Quota`, `Exclusive Write Budget` (including CoW shared-file deletion invariance), `max_dirty_bytes`, and per-workspace vs pool `max_concurrent_ops` (`SEC-007`, `SEC-009`), confirming throttled workspaces fail cleanly with `QuotaExceeded` while unthrottled sibling workspaces continue forward progress and reserves hold (`INV-028`).
- **Dependency Boundary & Regression Check:** Verify `crates/fs-core/Cargo.toml` / `cargo tree -p fs-core` contains zero protocol/storage/OS sandbox crates (`ADR-0001`), and run Stage 1 `INV` regression tests alongside all Stage 2 suites.

## Dependencies and Coordination

- **Blocked by:** `T0003` (`LinuxSandbox`), `T0005` (`MCP Server`), `T0006` (`Linux FUSE` + `ESTALE`), `T0007` (`HTTP API` + unified daemon).
- **Blocks:** none (closes Stage 2).
- **Coordination risks:** Requires running Linux kernel tests in WSL2 `archlinux` (`/dev/fuse`, `libfuse3`, `fusermount3`) in addition to Windows host `cargo test --workspace`.

## Acceptance

- [x] `cargo test --workspace` passes on host with zero warnings on non-Linux-gated tests and verifies `fs-core` has zero reverse dependencies on `redb`, `fuser`, `axum`, `rmcp`, or `tokio`.
- [x] WSL2 `archlinux` kernel FUSE exit-gate suite passes: `MCP` + `Linux FUSE` (`Strict Coherence`) + `HTTP` + `SDK` satisfy `INV-013` across `Managed` and `Overlay` workspaces, and `Rollback` triggers active `Notifier` invalidation returning `libc::ESTALE` under both `StrictCoherence` and `Balanced` modes (`INV-029`).
- [x] WSL2 `archlinux` `LinuxSandbox` (`SEC-011`) tests pass for both Landlock and User/Mount Namespace confinement plus honest `ENOTSUP` rejection (`INV-025`).
- [x] Multi-tenant security (`INV-011`, `INV-012`, `INV-021`) and `DualTrackQuota` / `max_dirty_bytes` / per-workspace concurrency stress (`SEC-007`, `SEC-009`, `INV-028`) pass alongside Stage 1 invariant regression suites.

## Out of Scope

- Stage 2.5 (`Passthrough`, `Hardlink FS-009`, `SEC-008`), Stage 3 (`work.pfs` `PortableImage` `INV-014`/`026`/`031`), and Stage 4+ (`Sync`/`Merge`/`Encryption`).
