# Wave 2.3: HTTP API (`Axum`) and `fs-server` Binary Entry Point

**Ticket ID:** T0007
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Complete Wave 2.3 of Stage 2B by exposing the `Axum` HTTP API (L2/L4 data-plane routes, control-plane lifecycle routes, and unified `Streamable HTTP` MCP endpoint) in `crates/fs-server`, sharing the exact same `HoopaCore`, unified cache, and `CapabilityToken` auth middleware, and delivering the runnable `fs-server` binary (`serve` and `mcp-stdio` modes).

## Affected Surfaces

- `crates/fs-server/Cargo.toml` — add `axum`, `tower`, and `clap` (or CLI argument parser) if not already added in `T0004`.
- `crates/fs-server/src/http/mod.rs`, `data_plane.rs`, `control_plane.rs`, `middleware.rs` (new) — `Axum` router, Bearer `CapabilityToken` & admin token extractors, JSON/octet-stream L2/L4 endpoints, control-plane endpoints, and mounted `MCP` Streamable HTTP route.
- `crates/fs-server/src/main.rs` (new) & `Cargo.toml` — standalone `fs-server` binary supporting `serve` (HTTP + Streamable HTTP MCP + dynamic FUSE mounts) and `mcp-stdio` (local `stdio` MCP over `HoopaCore`).

## Approach

- Implement `Axum` middleware extracting `Authorization: Bearer <token>`:
  - Data-plane routes require a valid `CapabilityToken`, resolve `(WorkspaceId, SessionId, CapabilitySet)` from `TokenStore`, and enforce `CapabilityRegistry` revocation before calling `DaemonState`'s bounded blocking dispatcher.
  - Control-plane routes (pool status, create/delete volume/workspace/overlay, issue/revoke `CapabilityToken`, mount/unmount Linux FUSE via `FuseManager`) require the dedicated admin control token.
- Expose L2/L4 data-plane HTTP endpoints over `FilesystemProvider` and `VersionEngine`:
  - `GET/PUT/DELETE` file content & metadata (`read`, `write`, `stat`, `readdir`, `mkdir`, `rename`, `symlink`, `apply_batch`), `watch_commits`, `snapshot`, `ephemeral_checkpoint`, `branch`, and `rollback`.
  - Mount `T0005`'s `Streamable HTTP` MCP handler onto the same `Axum` server so HTTP, MCP, and Linux FUSE share one process, one `HoopaCore`, and one cache (`INV-013`).
- Optionally wire `SandboxPolicy` startup flags or child-launcher configuration in `fs-server` via `crates/fs-platform::sandbox` (`SEC-011`) where applicable without changing VFS authority.

## Dependencies and Coordination

- **Blocked by:** `T0006` (Wave 2 requires `MCP Server` -> `Linux FUSE` before `HTTP API`, and control-plane routes mount `T0006`'s `FuseManager`).
- **Blocks:** `T0008` (Stage 2 exit gate tests concurrent `SDK + MCP + FUSE + HTTP` access).
- **Coordination risks:** Touches `crates/fs-server/src/lib.rs` and mounts `T0005` MCP HTTP router + `T0006` `FuseManager`.

## Acceptance

- [x] `Axum` HTTP server exposes authenticated L2/L4 data-plane endpoints, admin control-plane endpoints (workspace, overlay, token issue/revoke, FUSE mount/unmount), and the `Streamable HTTP` MCP route on one unified `DaemonState`.
- [x] Missing, invalid, or revoked `CapabilityToken`s and missing admin tokens fail deterministically with HTTP `401`/`403` (`INV-011`, `INV-021`).
- [x] Blocking core/storage work runs strictly via the bounded blocking dispatcher with zero per-workspace thread pools (`CONSTITUTION.md` Article 1 §5).
- [x] `fs-server` binary compiles and starts cleanly in both `serve` and `mcp-stdio` modes.

## Out of Scope

- Streaming multipart zero-copy optimizations (post-P0), TLS termination / KMS key integration (`Stage 4`), and remote multi-node HTTP coordination (`Stage 6`).
