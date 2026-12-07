# Stage 2 Isolation, Frozen-Lower Overlay, Dual-Mode Linux Sandbox, and Multi-Protocol Daemon Contracts

**Status:** Completed
**Date:** 2026-12-07

## Context

Stage 1 delivered the daemon-free embedded `HoopaCore` kernel (`fs-core`, `fs-storage`, `fs-cli`) with `ManagedProvider`, `HandleFastPath`, `BranchEpoch` `ESTALE` rollback, `DualTrackQuota`, and in-process `Namespace`/`Capability` enforcement ([ADR-0012](./0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md)). Entering Stage 2 (Phase 2 · Wave 2) requires closing remaining isolation gaps and delivering multi-tenant `FrozenLowerOverlay`, `LinuxSandbox` (`SEC-011`), and the multi-protocol `StandaloneDaemon` (`fs-server`) without violating `CONSTITUTION.md` Articles 1–4 or [ADR-0001](./0001-core-architecture-and-module-boundaries.md).

Four architectural choices required settlement before writing Stage 2 contracts:

1. **Isolation Hardening & Provider Seam:** Inspection of Stage 1 `fs-core` showed `Namespace::resolve_inode` errors on chained relative symlinks (`"nested relative symlink chain too deep"`), `DualTrackQuota` tracks `max_concurrent_ops` only globally despite a per-workspace field in `QuotaConfig`, `HandleFastPath` must verify `(WorkspaceId, SessionId)` ownership on every handle call, and `fs-core::provider` lacked a unified `FilesystemProvider` trait to serve both `ManagedProvider` and `OverlayProvider` identically across protocols.
2. **Frozen-Lower Scope for Stage 2A:** Supporting only in-pool `Snapshot`/`Commit` lowers would defer read-only host-directory overlay support until Stage 2.5/3, whereas shipping `PortableImage` (`work.pfs`) lowers belongs to Stage 3 (`fs-image`). Defining a backend-agnostic `FrozenLower` trait with both `SnapshotLower` and `HostDirFrozenLower` in Stage 2A validates cross-source `Extent Copy-up` early while keeping `work.pfs` pluggable in Stage 3 ([ADR-0002](./0002-p0-scope-convergence-and-wave-delivery.md)).
3. **Linux Sandbox (`SEC-011`) Mechanism:** Relying solely on `Landlock LSM` leaves mount-namespace/root-view confinement uncovered when unprivileged userns is available, while relying solely on `User/Mount Namespace` fails where unprivileged userns is restricted by host policy; wrapping external `bwrap` introduces an external binary dependency. Supporting both composable modes behind a unified capability-probing interface provides defense-in-depth with honest `ENOTSUP` rejection (`INV-025`).
4. **MCP Transport & Daemon Authentication:** Limiting MCP to `stdio` prevents multi-tenant daemon sharing alongside HTTP/FUSE, and header-only workspace selection without revocable tokens leaves multi-tenant `HTTP`/`MCP` access unauthenticated. Combining `stdio` + `Streamable HTTP` with revocable `CapabilityToken` Bearer authentication backed by `CapabilityRegistry` enforces `INV-011` and `INV-021` consistently across protocols.

## Decision

1. **Hardened Isolation & Unified `FilesystemProvider` Seam (`fs-core`):**
   - `Namespace` MUST resolve arbitrary multi-hop relative and absolute symlink chains up to 40 hops while enforcing logical root containment at every hop (`INV-012`) and validating symlink targets at creation.
   - `HandleFastPath` MUST validate strict handle-to-`(WorkspaceId, SessionId)` ownership on every handle operation alongside `BranchEpoch` (`INV-029`), `CapabilityRegistry` revocation (`INV-011`, `INV-021`), and `DualTrackQuota`.
   - `DualTrackQuota` MUST enforce both per-workspace and pool-wide `max_concurrent_ops` limits alongside `Workspace Logical Quota`, `Exclusive Write Budget`, and `max_dirty_bytes` (`SEC-007`, `SEC-009`, [ADR-0005](./0005-dual-track-quota-and-agent-primitives.md)).
   - Introduce a unified `FilesystemProvider` contract in `fs-core` implemented by both `ManagedProvider` and `OverlayProvider`.
2. **`FrozenLower` Trait, Dual Lower Implementations, and Core `Extent Copy-up` (`ADR-0002`, `ADR-0004`, Baseline v0.3 ADR-054):**
   - Define a read-only `FrozenLower` trait (`LowerOrigin`, inode/dentry lookup, readdir, range reads) in `fs-core`.
   - Ship two Stage 2A lower implementations: `SnapshotLower` (in-pool `Snapshot`/`Commit`) and `HostDirFrozenLower` (immutable read-only host directory snapshot/fingerprint; `PortableImage` `work.pfs` attaches to the same trait in Stage 3; live/mutable lower and `Passthrough` remain P1/Phase 2.5).
   - Implement `OverlayProvider` with `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, core `Extent Copy-up` (upper diff extents + read-only lower byte-range references), `Full Copy-up` fallback, and `Stable Overlay Inode` identity across copy-up, sharing `DirtyBufferManager`, `L1ImmutableBlobCache`, `HandleFastPath`, and `BranchEpoch` `ESTALE` semantics.
3. **Dual-Mode `LinuxSandbox` (`SEC-011`) in `crates/fs-platform`:**
   - Implement composable OS defense-in-depth confinement behind a cross-platform `SandboxPolicy` / `SandboxLauncher` seam supporting both:
     1. Unprivileged native kernel confinement: `Landlock LSM` (ABI-probed path rules) + `PR_SET_NO_NEW_PRIVS` + optional `seccomp-bpf` / `rlimit`.
     2. `Linux User/Mount Namespace` + `pivot_root`/`chroot` mount-view isolation.
   - Probe host kernel ABI/capabilities upfront; fail closed with explicit `ENOTSUP`/structured diagnostics when required primitives are unavailable (never silently downgrade, `INV-025`); return `ENOTSUP` on non-Linux hosts; never substitute OS sandboxing for VFS security checks (`CONSTITUTION.md` Article 3 §2).
4. **`StandaloneDaemon` (`fs-server`), Wave 2 Protocol Order, and `CapabilityToken` Auth:**
   - Strictly follow Wave 2 integration order ([ADR-0002](./0002-p0-scope-convergence-and-wave-delivery.md), `CONSTITUTION.md` Article 4 §4): **MCP Server → Linux FUSE (`fuser 0.19+`, [ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md)) → HTTP API (`Axum`)**.
   - `crates/fs-server` owns ONE authoritative `HoopaCore` writer and unified cache per persistent `StoragePool` (`CONSTITUTION.md` Article 1 §3) and offloads blocking core/storage calls from Tokio async protocol handlers to a bounded blocking pool with zero per-workspace/session thread pools (`CONSTITUTION.md` Article 1 §5).
   - `MCP Server` supports both `stdio` and `Streamable HTTP`. `HTTP` and `MCP` authenticate via revocable `CapabilityToken` Bearer tokens mapped to `(WorkspaceId, SessionId, CapabilitySet)` in `CapabilityRegistry`, plus a dedicated control-plane admin token for Pool, Workspace, Overlay, Token, and FUSE mount lifecycle management.
   - Linux FUSE mounts default to `Strict Coherence` (`FOPEN_DIRECT_IO`, zero TTL), support opt-in `Balanced` and `Exclusive Mount` profiles, wire `VersionEngine::InvalidationHook` to `Notifier::inval_inode`/`inval_entry`/`inc_epoch` + `libc::ESTALE` on rollback (`INV-029`), and reserve the P1/P2 `FUSE_PASSTHROUGH` extension hook.

## Consequences

- Preserves `fs-core` freedom from protocol, runtime, and OS-specific crates (`fuser`, `Axum`, `rmcp`, `Tokio`, Linux Landlock/namespace APIs) via static wiring in `fs-server` and Linux-gated `cfg(target_os = "linux")` dependencies in `fs-platform` ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)).
- Delivers cross-protocol `INV-013` coherence and `INV-029` `ESTALE` revocation across `SDK`, `CLI`, `MCP`, `Linux FUSE`, and `HTTP` through a single authoritative `HoopaCore` and unified cache.
- Requires real Linux kernel FUSE and Linux Sandbox exit-gate verification inside WSL2 `archlinux` (`/dev/fuse`, `libfuse3`, `fusermount3`, kernel Landlock/userns ABI probing) alongside cross-platform `cargo test --workspace`.
- Prepares Stage 3 (`work.pfs` `PortableImage` lower) to plug directly into `FrozenLower` without changing `OverlayProvider` or daemon protocol surfaces.
