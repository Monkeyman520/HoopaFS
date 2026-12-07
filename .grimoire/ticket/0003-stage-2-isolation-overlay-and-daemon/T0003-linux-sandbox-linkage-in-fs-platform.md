# Linux Sandbox Linkage in fs-platform

**Ticket ID:** T0003
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Scaffold `crates/fs-platform` and implement `SEC-011` `LinuxSandbox` supporting both composable confinement modes—(1) unprivileged native kernel `Landlock LSM` + `PR_SET_NO_NEW_PRIVS` + optional `seccomp-bpf`/`rlimit` and (2) `Linux User/Mount Namespace` + `pivot_root`/`chroot`—with upfront kernel ABI probing, honest `ENOTSUP` rejection (`INV-025`), and cross-platform compilation on Windows/macOS.

## Affected Surfaces

- `Cargo.toml` — add `crates/fs-platform` to workspace members with Linux-only dependencies gated behind `[target.'cfg(target_os = "linux")'.dependencies]`.
- `crates/fs-platform/Cargo.toml` & `crates/fs-platform/src/lib.rs` (new) — crate root exporting `sandbox` module and shared platform error/capability types.
- `crates/fs-platform/src/sandbox/mod.rs`, `landlock.rs`, `namespace.rs`, `stub.rs` (new) — `SandboxPolicy`, `SandboxCapabilities`, `probe_sandbox_capabilities()`, and `SandboxLauncher` executing child processes under configured confinement on Linux or returning `FsError::CapabilityUnsupported` (`ENOTSUP`) on non-Linux hosts.

## Approach

- Define a platform-neutral `SandboxPolicy` in `crates/fs-platform::sandbox` covering:
  - Target workspace root/mount path allowlist (read-only and read-write path rules),
  - `Landlock` + `PR_SET_NO_NEW_PRIVS` + optional `rlimit` (`RLIMIT_NOFILE`/`RLIMIT_AS`/`RLIMIT_FSIZE`) + optional `seccomp-bpf` profile,
  - `User/Mount Namespace` (`CLONE_NEWUSER` / `CLONE_NEWNS` + uid/gid map + `pivot_root`/`chroot` to isolated mount root),
  - Explicit `require_hard_enforcement` vs capability-probed mode flags so unsatisfied required primitives always fail with `ENOTSUP` and structured diagnostics (`INV-025`), never silently downgrading.
- Implement Linux backend (`#[cfg(target_os = "linux")]`) using direct Linux syscalls / safe Rust bindings without shelling out to external `bwrap`.
- Implement non-Linux stub (`#[cfg(not(target_os = "linux"))]`) so `cargo check --workspace` and `cargo test --workspace` compile cleanly on Windows and macOS while returning `ENOTSUP` (`CapabilityUnsupported`) when launching sandboxed processes.
- Add WSL2 `archlinux` integration tests verifying both Landlock confinement and User/Mount Namespace confinement on a real workspace directory and verifying negative capability-rejection cases.

## Dependencies and Coordination

- **Blocked by:** none.
- **Blocks:** `T0006` (adds `fuse` module into `crates/fs-platform`), `T0008` (Stage 2 exit-gate verification of `SEC-011`).
- **Coordination risks:** Shares root `Cargo.toml` with `T0001` (if run in parallel, `T0003` owns root `Cargo.toml` member addition) and shares `crates/fs-platform/Cargo.toml` + `src/lib.rs` with `T0006`.

## Acceptance

- [x] `cargo check --workspace` and `cargo test --workspace` pass on Windows host with non-Linux `sandbox` returning explicit `ENOTSUP` (`CapabilityUnsupported`) and zero silent downgrade (`INV-025`).
- [x] In WSL2 `archlinux`, `probe_sandbox_capabilities()` accurately detects host Landlock ABI and unprivileged user/mount namespace support.
- [x] In WSL2 `archlinux`, both Landlock (`+ PR_SET_NO_NEW_PRIVS + rlimit/seccomp`) confinement and User/Mount Namespace (`+ pivot_root/chroot`) confinement allow access to authorized workspace paths while kernel-denying access to unauthorized host paths.
- [x] Requesting an unsupported kernel sandbox primitive returns `ENOTSUP` (`CapabilityUnsupported`) rather than silently running unconfined (`INV-025`).

## Out of Scope

- macOS `sandbox-exec` / App Sandbox and Windows AppContainer / Job Objects (`SEC-015`, Stage 4 / P1); replacing VFS `Namespace`/`Capability`/`DualTrackQuota` checks.
