# Stage 2: Multi-Tenant Isolation, Frozen-Lower Overlay, and Multi-Protocol Standalone Daemon

**Spec ID:** 0003
**Status:** Implemented
**Date:** 2026-12-07
**Sources:** `CONSTITUTION.md`, [CONTEXT.md](../CONTEXT.md), [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), [ADR-0004](../adr/0004-rollback-epoch-revocation-and-gc-safety.md), [ADR-0005](../adr/0005-dual-track-quota-and-agent-primitives.md), [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md), [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [spec/0002](./0002-stage-1-embedded-core-kernel.md), and Stage 2 Phase 2 · Wave 2 user requirements.

## Requirements

### Stage 2A: Isolation Hardening, Dual-Track Quota, Frozen-Lower Overlay & Linux Sandbox

1. **Multi-Tenant Isolation Hardening (`SEC-002`–`SEC-006`, `INV-011`, `INV-012`, `INV-021`):**
   - `Namespace` enforces strict logical root containment across arbitrary multi-hop relative and absolute symlink chains (up to 40 hops), resolving chained symlinks without erroring prematurely on valid chains while rejecting any root escape (`..` or symlink traversal beyond `root_inode`) and validating symlink targets at creation.
   - `CapabilityRegistry` enforces read/write/create/delete/version-admin policies and immediate workspace/session revocation across both path operations and `HandleFastPath`.
   - `HandleRegistry` / `HandleFastPath` enforces strict handle-to-`(WorkspaceId, SessionId)` ownership binding on every operation so no session can read, write, flush, or close another workspace's or session's `HandleId`, alongside `BranchEpoch` (`INV-029`) and `DualTrackQuota` checks (`INV-021`).
2. **Dual-Track Quota & Concurrency/Dirty-Memory Throttling (`SEC-007`, `SEC-009`):**
   - Enforce independent `Workspace Logical Quota` (`O(1)` incremental visible bytes and inodes) and `Exclusive Write Budget` (un-reclaimed newly allocated physical `Blob` bytes isolated from shared CoW deletions).
   - Enforce `max_dirty_bytes` per workspace and BOTH per-workspace and pool-wide `max_concurrent_ops` concurrency limits in `DualTrackQuota`, returning explicit `QuotaExceeded` errors and releasing guards cleanly on drop without starving other workspaces.
   - Preserve `StoragePool` `Metadata`, `Maintenance`, and `Emergency` physical reserves (`INV-028`).
3. **Frozen-Lower Overlay Provider (`ADR-0002`, Baseline v0.3 ADR-054):**
   - Introduce a unified `FilesystemProvider` contract in `fs-core` implemented by `ManagedProvider` and `OverlayProvider`.
   - Define a backend-agnostic read-only `FrozenLower` trait (`LowerOrigin`, metadata/dentry lookup, readdir, byte-range read) with two Stage 2A implementations:
     1. `SnapshotLower` (in-pool immutable `Snapshot` / `Commit` lower).
     2. `HostDirFrozenLower` (immutable read-only host directory lower with fixed origin fingerprint/digest).
   - Implement `OverlayProvider` layering a writable `Managed` upper `Branch` over a `FrozenLower`:
     - `Whiteout` markers for deleted or overwritten lower entries and `Opaque Directory` markers for replaced directories.
     - `Metadata Copy-up` (`chmod`/`chown`/timestamps copy metadata to upper without duplicating lower file data blobs).
     - **`Extent Copy-up` (core mechanism)**: partial overwrites or truncates on a frozen lower file write only modified byte ranges to upper extents while retaining read-only lower byte-range references for untouched regions.
     - `Full Copy-up` fallback path when safe lower extent sharing does not apply.
     - `Stable Overlay Inode` identity preserved across copy-up and open handles (`INV-008` within the same `BranchEpoch`), sharing `DirtyBufferManager`, `L1ImmutableBlobCache`, `HandleFastPath`, `DualTrackQuota`, `apply_batch` (`INV-030`), and `Rollback` `ESTALE` (`INV-029`).
4. **Linux Sandbox Basic Linkage (`SEC-011`):**
   - Provide a cross-platform `SandboxPolicy` / `SandboxLauncher` seam in `crates/fs-platform::sandbox` supporting two composable Linux confinement modes:
     1. Unprivileged native kernel confinement: `Landlock LSM` (ABI-probed filesystem rules) + `PR_SET_NO_NEW_PRIVS` + optional `seccomp-bpf` / `rlimit`.
     2. `Linux User/Mount Namespace` + `pivot_root` / `chroot` mount-view isolation.
   - Probe host kernel capabilities upfront; reject unsatisfied required sandbox primitives with explicit `ENOTSUP` / structured diagnostics (zero silent downgrade, `INV-025`); return `ENOTSUP` on non-Linux hosts; never replace VFS security checks (`CONSTITUTION.md` Article 3 §2).

### Stage 2B: Multi-Protocol Standalone Daemon (`fs-server`, Wave 2: MCP → Linux FUSE → HTTP)

5. **Single Authoritative Core & Hybrid Runtime (`ADR-0001`):**
   - `crates/fs-server` hosts ONE authoritative `HoopaCore` writer and unified Cache (`DirtyBufferManager`, `L1ImmutableBlobCache`, `HandleRegistry`, `VersionEngine::InvalidationHook`) per persistent `StoragePool` (`CONSTITUTION.md` Article 1 §3).
   - Async protocol tasks (`Tokio`, `MCP`, `Axum`) offload blocking `HoopaCore`/storage operations to a bounded blocking pool; zero per-workspace or per-session thread pools (`CONSTITUTION.md` Article 1 §5).
   - `fs-core` MUST retain zero reverse dependencies on `fuser`, `Axum`, `rmcp`, `Tokio`, `redb`, or Linux sandbox crates (`ADR-0001`).
6. **Multi-Tenant Authentication & Revocation (`CapabilityToken`):**
   - Issue and verify revocable `Capability Bearer Tokens` binding `(WorkspaceId, SessionId, CapabilitySet)` and integrated with `CapabilityRegistry` for immediate revocation across `MCP` and `HTTP` (`INV-011`, `INV-021`).
   - Protect daemon control-plane operations (Pool/Workspace/Overlay/Token/FUSE-mount lifecycle) with a dedicated admin control token.
7. **Wave 2 Sequential Protocol Delivery (`ADR-0002`, `ADR-0011`):**
   - **Wave 2.1 — MCP Server:** Support both `stdio` and `Streamable HTTP` transports exposing L2 (`read_file`, `write_file`, `stat`, `list_dir`, `mkdir`, `unlink`, `rename`, `apply_batch`, `watch_commits`) and L4 (`snapshot`, `create_ephemeral_checkpoint`, `rollback`, `branch`) tools authenticated via `CapabilityToken` (or bound workspace for local `stdio`).
   - **Wave 2.2 — Linux FUSE (`crates/fs-platform::fuse`):** Implement production POSIX FUSE adapter using frozen `fuser 0.19+` (`ADR-0011`) defaulting to **`Strict Coherence`** (`FOPEN_DIRECT_IO`, `entry_ttl = 0`, `attr_ttl = 0`), with opt-in **`Balanced`** (`250 ms` TTL + kernel page cache) and **`Exclusive Mount`** (`60 s` TTL) profiles; wire `VersionEngine::InvalidationHook` to `Notifier::inval_inode` / `inval_entry` / `inc_epoch` and return `libc::ESTALE` on stale-epoch file descriptors (`INV-029`); reserve `FUSE_PASSTHROUGH` extension hook for P1/P2.
   - **Wave 2.3 — HTTP API (`Axum`):** Expose authenticated L2/L4 data-plane endpoints, control-plane lifecycle endpoints, and Streamable HTTP MCP endpoint on the unified server sharing the same `HoopaCore` and unified cache.

### Stage 2 Exit Gate

8. **Cross-Protocol Visibility, FUSE Invalidation, and Stress Verification:**
   - Concurrent multi-protocol reads/writes (`SDK` + `MCP` + `Linux FUSE` + `HTTP`) satisfy unified visibility (`INV-013`).
   - Branch `Rollback` actively invalidates Linux FUSE caches and returns `ESTALE` to open stale FUSE file descriptors and `HandleFastPath` handles while fresh opens observe the rolled-back state (`INV-029`).
   - Security isolation (`INV-011`, `INV-012`, `INV-021`, `SEC-011`), `FrozenLowerOverlay` (`Extent Copy-up`, `Whiteout`, `OpaqueDir`), and `DualTrackQuota` / `max_dirty_bytes` / per-workspace concurrency stress (`SEC-007`, `SEC-009`, `INV-028`) pass alongside Stage 1 invariant regression checks.

## Solution

Stage 2 expands the workspace to five production crates without altering `fs-core`'s strict dependency boundary:
- `crates/fs-core`: isolation hardening (`Namespace`, `HandleFastPath`, per-workspace + pool `DualTrackQuota`), `FilesystemProvider` trait, `FrozenLower` trait, `SnapshotLower`, and `OverlayProvider` (`Extent Copy-up`, `Whiteout`, `Opaque Directory`, `Metadata Copy-up`, `Full Copy-up`, `Stable Overlay Inode`).
- `crates/fs-storage`: `HostDirFrozenLower` implementing `FrozenLower` over immutable host directory trees with origin digest verification.
- `crates/fs-platform`: Linux-gated (`cfg(target_os = "linux")`) `fuser 0.19+` FUSE adapter + `InvalidationHook` bridge and dual-mode `LinuxSandbox` (`Landlock LSM` + `PR_SET_NO_NEW_PRIVS` + optional `seccomp`/`rlimit`, and `User/Mount Namespace` + `pivot_root`/`chroot`), returning `ENOTSUP` on non-Linux hosts.
- `crates/fs-server`: `StandaloneDaemon` hosting one authoritative `HoopaCore` + unified cache per `StoragePool`, bounded blocking executor, `WorkspaceRegistry`, `CapabilityToken` auth/revocation, `MCP Server` (`stdio` + `Streamable HTTP`), FUSE mount lifecycle manager, and `Axum` HTTP server.
- `crates/fs-cli`: optionally retains embedded SDK/CLI parity with Stage 1 while able to inspect or launch daemon/sandbox options without breaking Stage 1 CLI behavior.

### Seams

| Seam | Connects | Expects | Provides |
| --- | --- | --- | --- |
| `FilesystemProvider` | `fs-server` / `fs-platform` → `fs-core::provider::{ManagedProvider, OverlayProvider}` | `Workspace`, `Session`, `BranchId`, POSIX/`apply_batch` ops | Uniform `lookup`, `stat`, `readdir`, `open`, `create`, `mkdir`, `unlink`, `rmdir`, `rename`, `symlink`, `setattr`, `apply_batch` enforcing `Namespace`, `Capability`, `DualTrackQuota` |
| `FrozenLower` | `fs-core::provider::OverlayProvider` → `SnapshotLower` / `HostDirFrozenLower` (Stage 3: `PortableImage`) | Immutable `LowerOrigin`, inode/dentry lookup, `readdir`, `(inode, offset, len)` range read | Deterministic immutable lower view + range reads without loading whole blobs; `LowerOrigin` identity for snapshots/verification |
| `Isolation & DualTrackQuota` | All protocol adapters + `HandleFastPath` → `fs-core::isolation` | `WorkspaceId`, `SessionId`, `HandleId`, `CapabilitySet`, byte/inode/concurrency deltas | Multi-hop symlink containment (`INV-012`), handle ownership + capability revocation (`INV-011`, `INV-021`), per-workspace & pool op permits, dirty/logical/exclusive-physical quota enforcement |
| `InvalidationHook` | `fs-core::version::VersionEngine` → `fs-platform::fuse::FuserMount` | `BranchId`, incremented `BranchEpoch`, affected/dirty inodes | Active `fuser::Notifier` (`inval_inode`, `inval_entry`, `inc_epoch`) on `Rollback` + `libc::ESTALE` on prior-epoch FUSE handles (`INV-029`) |
| `SandboxLauncher` | `fs-server` / `fs-cli` → `fs-platform::sandbox` | `SandboxPolicy` (Landlock rules, `seccomp`/`rlimit`, User/Mount NS root) | Upfront capability probe, honest `ENOTSUP` on unsupported hosts/kernels (`INV-025`), child confinement execution |
| `CapabilityTokenAuth` | `HTTP` / `MCP Streamable HTTP` → `fs-server::auth` → `fs-core::isolation::CapabilityRegistry` | Bearer token header | Verified `(WorkspaceId, SessionId, CapabilitySet)` context or admin control context; immediate revocation via `CapabilityRegistry` |
| `HybridRuntimeDispatcher` | `Tokio`/`Axum`/`MCP` async tasks → bounded blocking pool → `HoopaCore` | Bounded queue capacity, request deadline/cancellation | Offloads sync `HoopaCore` & storage calls without blocking async worker threads or spawning per-workspace pools (`CONSTITUTION.md` Art. 1 §5) |

## End-to-End Tests

### Multi-Tenant Isolation, Symlink Containment, Handle Scope, Token Revocation & Dual-Track Quota Stress
- **Given:** Two workspaces (`ws-a`, `ws-b`) on the same `StoragePool` with distinct `Namespace` roots, tight `Workspace Logical Quota`, `Exclusive Write Budget`, `max_dirty_bytes`, and per-workspace `max_concurrent_ops`, accessed via `HandleFastPath` and `CapabilityToken` HTTP/MCP sessions.
- **When:** Attack/stress tasks attempt multi-hop relative and absolute symlink chain escapes (`..` beyond root), cross-workspace `HandleId` reuse, post-revocation reads/writes after token/session revocation, and concurrent bursts exceeding per-workspace `max_concurrent_ops`, `max_dirty_bytes`, `Workspace Logical Quota`, and `Exclusive Write Budget` (including deleting shared CoW lower files).
- **Then:** Multi-hop valid internal symlinks resolve accurately while any root escape returns `NamespaceEscape` (`INV-012`); cross-workspace handle calls and revoked tokens fail immediately (`INV-011`, `INV-021`); quota and concurrency limits reject excess ops with `QuotaExceeded` (`SEC-007`, `SEC-009`), deletions of shared CoW blobs do not distort `Exclusive Write Budget`, and healthy concurrent workspaces continue making progress (`INV-028`).

### Frozen-Lower Overlay (`SnapshotLower` and `HostDirFrozenLower`) with `Extent Copy-up`
- **Given:** Both a `SnapshotLower`-backed overlay workspace and a `HostDirFrozenLower`-backed overlay workspace containing multi-megabyte lower files and nested directories.
- **When:** A client executes `chmod`/`setattr` (`Metadata Copy-up`), deletes lower entries (`Whiteout`), replaces a lower directory with an empty upper directory (`Opaque Directory`), and overwrites a small 4 KiB offset inside a multi-megabyte lower file (`Extent Copy-up`) while holding an open handle across copy-up, followed by a `Branch` `Rollback`.
- **Then:** `Metadata Copy-up` writes zero new data blobs; deleted lower entries remain hidden (`ENOENT`/`NotFound`) and opaque directories hide prior lower children; `Extent Copy-up` allocates only the modified delta extent in upper storage while reads across modified + unmodified offsets assemble the exact merged bytes (`INV-003`); the overlay inode identity remains stable across copy-up; and `Rollback` switches `HEAD`, increments `Epoch`, and returns `ESTALE` to pre-rollback handles (`INV-029`).

### Linux Sandbox Dual-Mode Confinement (`SEC-011`) on WSL2 `archlinux`
- **Given:** A mounted workspace path and test child binary executed inside WSL2 `archlinux` under `SandboxPolicy`.
- **When:** Running (1) Landlock LSM + `PR_SET_NO_NEW_PRIVS` + `rlimit` confinement permitting only the target workspace path, (2) User/Mount Namespace + `pivot_root`/`chroot` isolation restricting root visibility, and (3) a negative capability test requesting an unsupported kernel feature or running on Windows.
- **Then:** Authorized reads/writes inside the workspace mount succeed while out-of-sandbox host path accesses are denied by the Linux kernel; unsupported primitives or non-Linux hosts fail honestly with `ENOTSUP` / structured diagnostics without silent downgrade (`INV-025`).

### Wave 2 Multi-Protocol Concurrent Visibility (`INV-013`)
- **Given:** `fs-server` running a single authoritative `HoopaCore` serving `MCP` (`stdio` and `Streamable HTTP`), `Linux FUSE` (`fuser`, default `Strict Coherence`) mounted on WSL2 `archlinux`, and `HTTP` (`Axum`) simultaneously against shared `Managed` and `FrozenLowerOverlay` workspaces.
- **When:** Concurrent clients write files via `HTTP`, execute `apply_batch` (`INV-030`) and `watch_commits` via `MCP`, and read/write/rename via POSIX operations on the `Linux FUSE` mount (and vice versa).
- **Then:** Every protocol immediately observes committed/active writes from all other protocols without stale caches or dirty-buffer overwrites (`INV-013`), and failed `apply_batch` operations roll back atomically with zero partial visibility (`INV-030`).

### FUSE Active Cache Invalidation & Rollback `ESTALE` (`INV-029`)
- **Given:** Open FUSE file descriptors on the WSL2 `archlinux` kernel mount under both default `Strict Coherence` (`FOPEN_DIRECT_IO`, zero TTL) and opt-in `Balanced` (`250 ms` TTL + kernel page cache), alongside active `HandleFastPath` handles.
- **When:** A `Branch` `Rollback` is triggered via `MCP` or `HTTP`.
- **Then:** `VersionEngine::InvalidationHook` invokes `fuser::Notifier` (`inval_inode` / `inval_entry` / `inc_epoch`), every pre-rollback open FUSE file descriptor and `HandleFastPath` handle returns `ESTALE` (`libc::ESTALE`) on subsequent read/write/flush, kernel-cached stale pages in `Balanced` mode are flushed, and newly opened FDs/handles observe the rolled-back state (`INV-029`).

## Decisions

- **Choice:** Harden `Namespace` multi-hop symlinks, `HandleFastPath` `(WorkspaceId, SessionId)` ownership binding, per-workspace + pool `DualTrackQuota` concurrency limits, and add a unified `FilesystemProvider` trait in `fs-core`.
  - **Reason/source:** Verified gaps in Stage 1 `fs-core`; [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0005](../adr/0005-dual-track-quota-and-agent-primitives.md).
- **Choice:** Abstract `FrozenLower` trait in `fs-core` and deliver both `SnapshotLower` and `HostDirFrozenLower` in Stage 2A with `Extent Copy-up` as core mechanism (deferring `work.pfs` lower to Stage 3).
  - **Reason/source:** User decision A1, [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), Baseline v0.3 ADR-054.
- **Choice:** Implement both composable `LinuxSandbox` modes (`Landlock LSM + PR_SET_NO_NEW_PRIVS + optional seccomp/rlimit` AND `User/Mount Namespace + pivot_root/chroot`) behind capability-probing `SandboxPolicy`/`SandboxLauncher` in `crates/fs-platform`.
  - **Reason/source:** User decision A2, [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), `CONSTITUTION.md` Article 3 §2.
- **Choice:** Deliver `fs-server` strictly in Wave 2 order (`MCP → Linux FUSE → HTTP`) with `MCP` supporting `stdio` + `Streamable HTTP`, unified `CapabilityToken` Bearer auth + admin control token, and `fuser 0.19+` defaulting to `Strict Coherence`.
  - **Reason/source:** User decision A3, [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md), [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md).
- **Choice (Explicit Low-Risk Assumptions):**
  - Gate Linux-only `fuser`, Landlock, and namespace dependencies in root `Cargo.toml` under `[target.'cfg(target_os = "linux")'.dependencies]` so Windows/macOS builds and cross-platform unit tests remain green.
  - Execute real Linux kernel FUSE and Linux Sandbox exit-gate tests in WSL2 `archlinux` (`/dev/fuse`, `libfuse3`, `/usr/sbin/fusermount3`), matching [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md).
  - Provide `fs-server` binary subcommands/modes for standalone server (`serve`) and `stdio` MCP (`mcp-stdio`).
  - `HostDirFrozenLower` fingerprints immutable host directory state at attach time and treats external host mutations as unsupported in P0 (Live Lower / `Passthrough` remain Stage 2.5/P1).

## Test Plan

- **Cross-Platform Workspace Suites (`cargo test --workspace`):** Unit and integration tests for `fs-core` isolation hardening, `DualTrackQuota` per-workspace/pool throttling, `OverlayProvider` (`SnapshotLower` & `HostDirFrozenLower`, `Extent Copy-up`, `Whiteout`, `OpaqueDir`, `Metadata Copy-up`, `Full Copy-up`, `ESTALE`), `fs-platform` non-Linux `ENOTSUP` behavior, `fs-server` `CapabilityToken` auth/revocation, bounded blocking pool execution, `MCP` (`stdio` & `Streamable HTTP`), `Axum` HTTP routes, and dependency-boundary verification (`fs-core` free of protocol/storage crates).
- **WSL2 `archlinux` Kernel Exit-Gate Suite (`wsl -d archlinux ... cargo test ...`):** Real kernel-mounted `fuser` FUSE tests (`Strict Coherence`, `Balanced` invalidation, `Exclusive Mount`), `MCP` + `FUSE` + `HTTP` concurrent `INV-013` visibility, `Rollback` active `Notifier` invalidation + `libc::ESTALE` (`INV-029`), and dual-mode `LinuxSandbox` (`Landlock` + `User/Mount NS`) confinement verification.
- **Security & Quota Stress Harness:** Multi-worker concurrency tests hammering `DualTrackQuota`, `max_dirty_bytes`, per-workspace `max_concurrent_ops`, symlink loop/escape fuzz vectors, cross-workspace handle spoofing, and live token revocation under load.

## Out of Scope

- `Passthrough Provider` (`openat2`), `Hardlink` (`FS-009`, `link()` continues returning `ENOTSUP` with `nlink = 1`), and `SEC-008` IOPS/bandwidth quotas (Stage 2.5 / P1 per [ADR-0002](../adr/0002-p0-scope-convergence-and-wave-delivery.md)).
- `PortableImage` (`work.pfs` 64 KiB BLAKE3 Merkle tree, `Lazy Mount`, `INV-014`, `INV-026`, `INV-031`) and `work.pfs`-backed `FrozenLower` (Stage 3 / `fs-image`).
- `Full Encryption` (`SEC-012`/`013`, `INV-017`), `Sync`/`Merge` (`INV-015`, `INV-016`), `S3`/`OpenDAL`, macOS/Windows native FUSE/Sandbox (`macFUSE`/`WinFsp`), active `FUSE_PASSTHROUGH` implementation (hook reserved only), and distributed consensus/sharding.

## Future Evolution

- **Stage 2.5 (Phase 2.5):** Adds `Passthrough Provider` (`openat2` + TOCTOU hardening), `Hardlink` (`FS-009`, activating `INV-007`), and `SEC-008` IOPS/bandwidth shaping.
- **Stage 3 (`fs-image`):** Plugs `work.pfs` `PortableImage` directly into Stage 2A's `FrozenLower` trait for read-only `Lazy Mount` + writable `OverlayProvider` (`IMG-004`, `IMG-005`).
- **Stage 5 / P1–P2:** Enables kernel `FUSE_PASSTHROUGH` via the reserved Linux FUSE extension hook for read-only lower/immutable blobs when host kernel supports it.
