# T0007: Desktop Native Mounts (WinFsp, Loopback NFSv3, macFUSE) and Windows/macOS Sandbox Linkage

**Status:** Done
**Track:** Stage 5B (Sync, Merge & Desktop Platform)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0011](../../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0013](../../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`crates/fs-platform` exposes a unified `MountAdapter` / `DesktopMountAdapter` surface delivering Windows dynamic `winfsp-x64.dll` mounting + Job/RestrictedToken Sandbox (`SEC-015`), a cross-platform pure-Rust loopback `NFSv3` TCP server, and macOS `macFUSE` + `sandbox-exec` Seatbelt integration with honest `INV-025` capability probing and `AuditSink` instrumentation.

## Scope & Files

- `crates/fs-platform/Cargo.toml` & `crates/fs-platform/src/lib.rs` — add `MountAdapter` trait (`capabilities`, `mount`, `unmount`, `invalidate_branch`), Windows `windows-sys` (Job Object / Restricted Token / `LoadLibraryW` dynamic `winfsp-x64.dll`), and optional audit wiring.
- `crates/fs-platform/src/winfsp/` — implement Windows WinFsp adapter (`#[cfg(target_os = "windows")]` + cross-platform capability stub):
  - Runtime dynamic loader for `winfsp-x64.dll` (compiles cleanly with zero WinFsp SDK installed; reports `FsError::CapabilityUnsupported` per `INV-025` when driver DLL is missing);
  - Complete filesystem dispatch table (`GetVolumeInfo`, `Open`, `Create`, `Cleanup`, `Close`, `Read`, `Write`, `Flush`, `GetFileInfo`, `SetBasicInfo`/`SetFileSize`, `Rename`, `ReadDirectory`, `SetDelete`) bridging to `FilesystemProvider` / `HandleFastPath` with `BranchEpoch` `ESTALE` handling and `AuditEvent` hooks.
- `crates/fs-platform/src/nfs/` — implement pure-Rust loopback `NFSv3` (RFC 1813 + `MOUNT`v3 + `PORTMAP` / direct TCP port option + ONC-RPC/XDR codec) over a `FilesystemProvider`:
  - Supports `GETATTR`, `SETATTR`, `LOOKUP`, `ACCESS`, `READLINK`, `READ`, `WRITE`, `CREATE`, `MKDIR`, `SYMLINK`, `REMOVE`, `RMDIR`, `RENAME`, `READDIR`, `READDIRPLUS`, `FSSTAT`, `FSINFO`, `PATHCONF`, `COMMIT`;
  - Runnable and protocol-testable on **Windows, Linux, and macOS** over `127.0.0.1` loopback TCP, plus macOS `mount_nfs` command helper.
- `crates/fs-platform/src/macfuse/` — implement `#[cfg(target_os = "macos")]` `macFUSE` mount adapter (with honest non-macOS `CapabilityUnsupported` stub) sharing coherence/epoch invalidation semantics with `FuserMount`.
- `crates/fs-platform/src/sandbox/` — extend `SandboxLauncher` & `probe_sandbox_capabilities()`:
  - **Windows (`windows.rs`)**: Win32 `Job Object` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, active-process/memory bounds) + `Restricted Token` / Low Integrity SID + path ACL/working-dir confinement, updating `SandboxCapabilities` honestly.
  - **macOS (`macos.rs`)**: deterministic `sandbox-exec` Seatbelt `.sb` profile generator (allow-only `allowed_ro_paths`, `allowed_rw_paths`, `mount_root`, deny host escape) + launcher (`#[cfg(target_os = "macos")]`).

## Approach

- Treat `winfsp-x64.dll` absence or non-matching OS cleanly via `FsError::CapabilityUnsupported` (`INV-025`) rather than build-time linkage errors or silent no-ops.
- Share `SandboxPolicy` path normalization and `AuditSink` logging uniformly across Linux, Windows, and macOS sandbox launchers; keep `LinuxSandbox` and `FuserMount` untouched and regression-free.

## Dependencies and Coordination

- **Blocked by:** `T0001`.
- **Blocks:** `T0008`.
- **Coordination risks:** Runs in parallel with `T0002`–`T0006`; isolated to `crates/fs-platform`.

## Acceptance

- [ ] `cargo test -p fs-platform` passes on Windows: dynamic `winfsp-x64.dll` probe reports `CapabilityUnsupported` when absent (`INV-025`) and dispatcher unit tests validate `Open`/`Read`/`Write`/`Rename`/`ReadDirectory`/`StaleEpoch` mapping (plus gated real mount E2E when WinFsp is present).
- [ ] Windows Sandbox tests verify `Job Object` + `Restricted Token` process launch, resource limit enforcement, and denied unauthorized host-path access (`SEC-015`).
- [ ] Cross-platform loopback `NFSv3` protocol E2E suite passes RPC/XDR roundtrips (`LOOKUP`, `GETATTR`, `CREATE`, `WRITE`, `READ`, `READDIRPLUS`, `RENAME`, `REMOVE`, `SYMLINK`, `COMMIT`) against an in-memory/Pack HoopaFS workspace.
- [ ] Seatbelt `.sb` profile generator unit tests pass cross-platform and `#[cfg(target_os = "macos")]` `macFUSE`/`Seatbelt` modules compile cleanly (`cargo check` / unit tests).
- [ ] WSL2 `archlinux` Linux `cargo test -p fs-platform` confirms `FuserMount` and `LinuxSandbox` remain green.

## Out of Scope

- `FUSE_PASSTHROUGH` kernel bypass (Phase 5) and Windows SMB/Dokany alternative drivers.
