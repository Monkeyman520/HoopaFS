# Stage 2: Multi-Tenant Isolation, Frozen-Lower Overlay, and Multi-Protocol Standalone Daemon

**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Ticket folder:** .grimoire/ticket/0003-stage-2-isolation-overlay-and-daemon/

## Overview

Stage 2 (Phase 2 · Wave 2) builds multi-tenant isolation hardening, `FrozenLowerOverlay` (`Extent Copy-up`), dual-mode `LinuxSandbox` (`SEC-011`), and the single-writer `StandaloneDaemon` (`fs-server`) atop the Stage 1 `HoopaCore` kernel. Delivery splits cleanly into Stage 2A (isolation, dual-track quota hardening, overlay, and Linux sandbox) and Stage 2B (sequential Wave 2 protocol rollout: `MCP Server -> Linux FUSE -> HTTP API`) while preserving `fs-core` independence from concrete protocol and OS crates.

## Delivery Surfaces

- `Cargo.toml` — workspace registration for `crates/fs-platform` and `crates/fs-server` with Linux-gated dependencies (`[target.'cfg(target_os = "linux")'.dependencies]`).
- `crates/fs-core` — multi-hop symlink containment (`Namespace`), `(WorkspaceId, SessionId)` handle ownership binding (`HandleFastPath`), per-workspace + pool `DualTrackQuota` concurrency throttling, unified `FilesystemProvider` trait, `FrozenLower` trait, `SnapshotLower`, and `OverlayProvider` (`Whiteout`, `Opaque Directory`, `Metadata Copy-up`, `Extent Copy-up`, `Full Copy-up`, stable overlay inode).
- `crates/fs-storage` — `HostDirFrozenLower` immutable host-directory lower implementation.
- `crates/fs-platform` — dual-mode `LinuxSandbox` (`Landlock LSM` + `PR_SET_NO_NEW_PRIVS` + optional `seccomp`/`rlimit`, and `User/Mount Namespace` + `pivot_root`/`chroot`), production `fuser 0.19+` Linux FUSE adapter (`Strict Coherence` default, `Balanced`, `Exclusive Mount`), `InvalidationHook` -> `Notifier` `ESTALE` wiring, and reserved `FUSE_PASSTHROUGH` hook.
- `crates/fs-server` — authoritative single-Core `StandaloneDaemon`, bounded blocking pool dispatcher, `WorkspaceRegistry`, revocable `CapabilityToken` Bearer auth + admin control token, `MCP Server` (`stdio` + `Streamable HTTP`), FUSE mount manager, and `Axum` HTTP API.
- `tests/` — Stage 2 cross-protocol `INV-013`, FUSE `ESTALE` (`INV-029`), overlay, sandbox, and security/quota stress exit-gate suite (including WSL2 `archlinux` kernel tests).

## Dependencies

| Producer | Consumer | Why consumer cannot proceed first |
| --- | --- | --- |
| T0001 | T0002 | `OverlayProvider` implements the unified `FilesystemProvider` seam and relies on hardened symlink, handle ownership, and per-workspace quota enforcement |
| T0001 | T0004 | `WorkspaceRegistry` and `CapabilityToken` auth bind `CapabilityRegistry`, `FilesystemProvider`, and per-workspace `DualTrackQuota` limits |
| T0002 | T0004 | `fs-server` `WorkspaceRegistry` must mount both `ManagedProvider` and `OverlayProvider` (`SnapshotLower` / `HostDirFrozenLower`) workspaces |
| T0002 | T0006 | Linux FUSE adapter serves unified `FilesystemProvider` views (both `Managed` and `Overlay`) and relies on shared `BranchEpoch` / `DirtyBuffer` semantics |
| T0003 | T0006 | `crates/fs-platform` scaffolding and Linux-gated workspace dependencies are established in T0003 alongside `sandbox`, shared with `fuse` |
| T0004 | T0005 | `MCP Server` requires the authoritative `HoopaCore` runtime, bounded blocking dispatcher, `WorkspaceRegistry`, and `CapabilityToken` auth |
| T0005 | T0006 | Wave 2 sequence ([ADR-0002](../../adr/0002-p0-scope-convergence-and-wave-delivery.md)) mandates `MCP Server` integration and verification before `Linux FUSE` |
| T0006 | T0007 | Wave 2 sequence mandates `Linux FUSE` integration and `InvalidationHook` verification before `HTTP API` |
| T0003 | T0008 | Stage 2 exit gate verifies `LinuxSandbox` (`SEC-011`) confinement and honest `ENOTSUP` probing |
| T0005 | T0008 | Stage 2 exit gate verifies `MCP` (`stdio` & `Streamable HTTP`) cross-protocol visibility (`INV-013`) and token revocation |
| T0006 | T0008 | Stage 2 exit gate verifies WSL2 `archlinux` kernel FUSE `Strict Coherence` (`INV-013`) and active rollback invalidation + `ESTALE` (`INV-029`) |
| T0007 | T0008 | Stage 2 exit gate verifies `HTTP API` alongside `MCP`, `Linux FUSE`, and `SDK` under concurrent multi-protocol load and quota stress |

## Coordination

| Tickets | Risk | Strategy |
| --- | --- | --- |
| T0001, T0003 | Root `Cargo.toml` edits if `fs-platform` is added alongside `fs-core` work | T0003 adds `crates/fs-platform` to root `Cargo.toml`; T0001 touches only `crates/fs-core` |
| T0003, T0006 | Shared `crates/fs-platform/Cargo.toml` and `crates/fs-platform/src/lib.rs` | T0003 owns `sandbox` module and initial crate scaffold; T0006 adds `fuse` module and `fuser` dependency |
| T0004, T0005, T0006, T0007 | Shared `crates/fs-server/src/lib.rs` and router/CLI wiring | T0004 establishes `RuntimeState`, `WorkspaceRegistry`, and `AuthService`; T0005 adds `mcp` module; T0006 adds `fuse_mgr`; T0007 wires `http` routes and daemon binary entry point |

## Recommended Order

1. **Stage 2A Parallel Start:** Run `T0001` (`fs-core` isolation hardening + `FilesystemProvider`) and `T0003` (`fs-platform` Linux Sandbox) in parallel.
2. **Stage 2A Overlay:** Run `T0002` (`FrozenLower` + `OverlayProvider` + `Extent Copy-up`) after `T0001`.
3. **Stage 2B Daemon Foundation:** Run `T0004` (`fs-server` Core/Runtime/Token Auth/Workspace Registry) after `T0001` and `T0002`.
4. **Stage 2B Wave 2.1 (MCP):** Run `T0005` (`MCP Server` `stdio` + `Streamable HTTP`) after `T0004`.
5. **Stage 2B Wave 2.2 (Linux FUSE):** Run `T0006` (`fuser` Linux FUSE adapter + `InvalidationHook` `ESTALE`) after `T0002`, `T0003`, and `T0005`.
6. **Stage 2B Wave 2.3 (HTTP):** Run `T0007` (`Axum` HTTP API + `fs-server` binary) after `T0006`.
7. **Stage 2 Exit Gate:** Run `T0008` (multi-protocol `INV-013`, FUSE `ESTALE`, overlay, sandbox, and quota stress verification) after `T0003`, `T0005`, `T0006`, and `T0007`.

## Ticket Index

| Ticket | File | Outcome |
| --- | --- | --- |
| T0001 | [T0001-isolation-hardening-symlink-handle-scope-and-quota-limits.md](./T0001-isolation-hardening-symlink-handle-scope-and-quota-limits.md) | Harden multi-hop symlink root containment, handle ownership binding, per-workspace concurrency throttling, and unified `FilesystemProvider` seam |
| T0002 | [T0002-frozen-lower-overlay-provider-and-extent-copy-up.md](./T0002-frozen-lower-overlay-provider-and-extent-copy-up.md) | Deliver `FrozenLower` (`SnapshotLower` + `HostDirFrozenLower`) and `OverlayProvider` with `Extent Copy-up`, `Whiteout`, `OpaqueDir`, and stable inodes |
| T0003 | [T0003-linux-sandbox-linkage-in-fs-platform.md](./T0003-linux-sandbox-linkage-in-fs-platform.md) | Scaffold `crates/fs-platform` with dual-mode `LinuxSandbox` (`Landlock` + `User/Mount NS`), capability probing, and non-Linux `ENOTSUP` |
| T0004 | [T0004-daemon-core-runtime-token-auth-and-workspace-registry.md](./T0004-daemon-core-runtime-token-auth-and-workspace-registry.md) | Scaffold `crates/fs-server` with single authoritative `HoopaCore`, bounded blocking executor, `WorkspaceRegistry`, and revocable `CapabilityToken` auth |
| T0005 | [T0005-wave2-mcp-server-stdio-and-streamable-http.md](./T0005-wave2-mcp-server-stdio-and-streamable-http.md) | Integrate Wave 2.1 `MCP Server` (`stdio` + `Streamable HTTP`) with `CapabilityToken` enforcement over shared `HoopaCore` |
| T0006 | [T0006-wave2-linux-fuse-adapter-coherence-and-estale.md](./T0006-wave2-linux-fuse-adapter-coherence-and-estale.md) | Integrate Wave 2.2 `fuser 0.19+` Linux FUSE adapter (`Strict Coherence` default, active rollback invalidation, `ESTALE`) and daemon mount manager |
| T0007 | [T0007-wave2-http-api-and-daemon-cli-control.md](./T0007-wave2-http-api-and-daemon-cli-control.md) | Integrate Wave 2.3 `Axum` HTTP API (data + control plane + Streamable HTTP MCP route) and `fs-server` binary entry point |
| T0008 | [T0008-stage-2-multi-protocol-coherence-security-and-quota-exit-gate.md](./T0008-stage-2-multi-protocol-coherence-security-and-quota-exit-gate.md) | Verify Stage 2 exit gate: cross-protocol `INV-013`, FUSE rollback `ESTALE` (`INV-029`) in WSL2, overlay, sandbox, and security/quota stress |
