# Daemon Core Runtime, Capability Token Auth, and Workspace Registry

**Ticket ID:** T0004
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Scaffold `crates/fs-server` hosting one authoritative `HoopaCore` writer and unified Cache per `StoragePool`, a hybrid Tokio + bounded blocking IO dispatcher (zero per-workspace/session thread pools), a `WorkspaceRegistry` managing `ManagedProvider` and `OverlayProvider` workspaces, and revocable `CapabilityToken` Bearer authentication backed by `CapabilityRegistry`.

## Affected Surfaces

- `Cargo.toml` — add `crates/fs-server` to workspace members (and `tokio` / `axum` / `rmcp` dependencies as needed).
- `crates/fs-server/Cargo.toml` & `crates/fs-server/src/lib.rs` (new) — server crate root and `ServerConfig` (pool path/backend config, blocking pool size, queue bounds, bind address, admin token).
- `crates/fs-server/src/runtime.rs` (new) — single authoritative `HoopaCore` ownership + bounded blocking pool (`spawn_blocking` / semaphore-bounded dispatcher) preserving `CONSTITUTION.md` Article 1 §3 & §5.
- `crates/fs-server/src/workspace_registry.rs` (new) — lifecycle management for `Managed` and `FrozenLowerOverlay` (`SnapshotLower` / `HostDirFrozenLower`) workspaces, volumes, branches, and shared `DirtyBufferManager` / `L1ImmutableBlobCache` / `VersionEngine`.
- `crates/fs-server/src/auth.rs` (new) — `CapabilityToken` issuance, hashed/constant-time verification, `(WorkspaceId, SessionId, CapabilitySet)` binding, instant revocation synchronized with `fs-core::isolation::CapabilityRegistry`, and separate admin control token verification.

## Approach

- Enforce `CONSTITUTION.md` Article 1 §3 by opening/holding a single `HoopaCore` instance per `StoragePool` inside `DaemonState` shared via `Arc` across all protocol adapters (`MCP`, `Linux FUSE`, `HTTP`).
- Enforce `CONSTITUTION.md` Article 1 §5 by routing all async protocol requests through a single bounded blocking semaphore/pool with explicit request queue capacity and cancellation propagation—never spawning per-workspace or per-session threads or pools.
- Maintain `WorkspaceRegistry` mapping `WorkspaceId` -> `(Workspace, Arc<dyn FilesystemProvider>)`, allowing both `ManagedProvider` and `OverlayProvider` workspaces to share the same `HoopaCore`, `HandleFastPath`, `DirtyBufferManager`, `L1ImmutableBlobCache`, and `DualTrackQuota`.
- Implement `TokenStore` issuing opaque `CapabilityToken` secrets (storing BLAKE3 token hashes in memory, returning plaintext once on creation) bound to `(WorkspaceId, SessionId, CapabilitySet)`; revoking a token immediately revokes its `SessionId` in `CapabilityRegistry` so even already-open `HandleId`s fail on next IO (`INV-011`, `INV-021`).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`FilesystemProvider`, handle ownership, per-workspace concurrency limits), `T0002` (`OverlayProvider` + `FrozenLower` implementations).
- **Blocks:** `T0005` (`MCP Server`), and transitively `T0006` (`Linux FUSE` manager) and `T0007` (`HTTP API`).
- **Coordination risks:** Owns initial `crates/fs-server` layout consumed by `T0005`, `T0006`, and `T0007`.

## Acceptance

- [x] `DaemonState` holds exactly one authoritative `HoopaCore` per `StoragePool` and routes blocking calls through a bounded blocking dispatcher with configurable max concurrency and zero per-workspace thread pools.
- [x] `WorkspaceRegistry` creates, looks up, and closes both `Managed` and `FrozenLowerOverlay` (`SnapshotLower` and `HostDirFrozenLower`) workspaces over the shared `HoopaCore` and cache.
- [x] `CapabilityToken` verification resolves `(WorkspaceId, SessionId, CapabilitySet)`, rejects invalid/expired/missing tokens, separates data-plane tokens from the admin control token, and immediate token revocation blocks subsequent operations including existing open handles (`INV-011`, `INV-021`).
- [x] `fs-core` remains strictly decoupled from `tokio`, `axum`, `rmcp`, and `fuser` (`ADR-0001`).

## Out of Scope

- `MCP` tool handlers (`T0005`), `Linux FUSE` mounting (`T0006`), `Axum` HTTP routes (`T0007`), and `Full Encryption`/KMS key slots (`Stage 4`).
