# Wave 2.1: MCP Server (`stdio` and `Streamable HTTP`)

**Ticket ID:** T0005
**Source:** [0003-stage-2-isolation-overlay-and-daemon.md](../../spec/0003-stage-2-isolation-overlay-and-daemon.md)
**Status:** Done

## Goal

Complete Wave 2.1 of Stage 2B by integrating the `MCP Server` (`rmcp` or equivalent MCP JSON-RPC protocol handler) inside `crates/fs-server` over both `stdio` and `Streamable HTTP`, exposing L2 and L4 filesystem/agent tools backed by the shared authoritative `HoopaCore`, `WorkspaceRegistry`, and `CapabilityToken` enforcement.

## Affected Surfaces

- `crates/fs-server/Cargo.toml` — add MCP protocol dependencies (`rmcp` or equivalent MCP transport crate).
- `crates/fs-server/src/mcp/mod.rs`, `tools.rs`, `transport.rs` (new) — MCP tool definitions, `stdio` server loop, and `Streamable HTTP` handler builder.
- `crates/fs-server/src/lib.rs` — export `mcp` module and `DaemonState` MCP service hooks.

## Approach

- Expose L2 tools over `FilesystemProvider` (`Managed` and `Overlay` uniformly):
  - `read_file`, `write_file`, `stat`, `list_dir`, `mkdir`, `unlink`, `rename`, `symlink`, `apply_batch` (`FS-017` / `INV-030`), and `watch_commits` (`EVT-001` / `INV-027`).
- Expose L4 version/agent tools over `VersionEngine`:
  - `create_snapshot`, `create_ephemeral_checkpoint` (`VER-013`), `rollback_ephemeral_checkpoint`, `create_branch`, `rollback` (`INV-029` `ESTALE`), and `commit_branch`.
- Authenticate `Streamable HTTP` requests via `CapabilityToken` Bearer authentication (rejecting missing/invalid/revoked tokens and enforcing workspace/session `CapabilitySet`), while `stdio` mode binds explicitly to its configured local `(WorkspaceId, SessionId, CapabilitySet)` / token context.
- Dispatch all blocking `HoopaCore` calls through `DaemonState`'s bounded blocking dispatcher (`CONSTITUTION.md` Article 1 §5), mapping `FsError` variants (`NamespaceEscape`, `PermissionDenied`, `QuotaExceeded`, `StaleEpoch`, `CapabilityUnsupported`, `NotFound`, `Conflict`) to structured MCP tool errors.

## Dependencies and Coordination

- **Blocked by:** `T0004` (requires `DaemonState`, `WorkspaceRegistry`, `TokenStore`, and bounded blocking dispatcher).
- **Blocks:** `T0006` (Wave 2 protocol order requires `MCP Server` integrated before `Linux FUSE`), `T0008` (Stage 2 exit gate).
- **Coordination risks:** `T0007` mounts the `Streamable HTTP` MCP endpoint onto the unified `Axum` router; expose a clean router/handler constructor in `mcp::transport` here.

## Acceptance

- [x] `MCP Server` runs over both `stdio` and `Streamable HTTP` using the single authoritative `HoopaCore` and unified cache (`INV-013`).
- [x] All L2 (`read_file`, `write_file`, `stat`, `list_dir`, `mkdir`, `unlink`, `rename`, `apply_batch`, `watch_commits`) and L4 (`snapshot`, `ephemeral_checkpoint`, `branch`, `rollback`) tools work across both `Managed` and `FrozenLowerOverlay` workspaces.
- [x] `apply_batch` preserves all-or-nothing atomicity (`INV-030`), `Namespace` prevents root/symlink escapes (`INV-012`), and revoked `CapabilityToken`s are rejected immediately (`INV-011`, `INV-021`).
- [x] Cross-platform `cargo test -p fs-server` passes for `stdio` and `Streamable HTTP` MCP tool execution and error mapping.

## Out of Scope

- `Linux FUSE` mounting (`T0006`), general `HTTP` REST routes (`T0007`), and P1 Diff/Merge/Sync MCP tools (`Stage 4`).
