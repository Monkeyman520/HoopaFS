# CLI and Daemon Integration for Portable Images and Native Backup

**Ticket ID:** T0006
**Source:** [0004-stage-3-portable-image-and-cross-platform-p0.md](../../spec/0004-stage-3-portable-image-and-cross-platform-p0.md)
**Status:** Done

## Goal

Expose Stage 3 `.pfs` and `NativeBackup` workflows cleanly through `crates/fs-cli` (`image` and `backup` subcommands) and `crates/fs-server` (`WorkspaceRegistry`, `HTTP`, `MCP`, and `Linux FUSE`) for read-only `.pfs` `Lazy Mount` workspaces (`IMG-004`) and `.pfs + Writable Overlay` workspaces (`IMG-005`).

## Affected Surfaces

- `crates/fs-cli/Cargo.toml` & `crates/fs-cli/src/lib.rs` — add `image {export, verify, inspect, restore, mount}` and `backup {create, verify, restore}` subcommands supporting `--scope`, `--selector`, `--portability`, `--strict-git`, `--overlay`, and `--json` output with structured exit codes.
- `crates/fs-server/Cargo.toml`, `crates/fs-server/src/workspace_registry.rs`, `crates/fs-server/src/http/control_plane.rs` (plus `mcp/` and `fuse_mgr.rs` if schema descriptions/mount modes need updates) — add `OverlayLowerSpec::PortableImage { path, selector }` and read-only `.pfs` `Lazy Mount` workspace registration sharing `DaemonState`'s single authoritative `HoopaCore`, bounded blocking dispatcher, `CapabilityToken` auth, and `InvalidationHook`.

## Approach

- In `fs-cli`, wire `image` and `backup` commands cleanly without breaking existing Stage 1/2 `pool`, `vol`, `branch`, `snap`, `checkpoint`, `read`, `write`, `batch`, or `gc` commands; return existing structured error exit codes (`IncompatibleFormat`, `CorruptionDetected` / `PortabilityViolation`, `CapabilityUnsupported`).
- In `fs-server::WorkspaceRegistry`:
  - Handle `OverlayLowerSpec::PortableImage { path, selector }` in `create_overlay` by opening `PortableImageLower::open(&path, selector)` and passing `Arc<dyn FrozenLower>` into `HoopaCore::open_overlay_provider`.
  - Add read-only `.pfs` `Lazy Mount` workspace creation (`create_portable_ro` or `PortableImageMountSpec`) enforcing `CapabilitySet::read_only()` and rejecting any write/mutate/unlink/mkdir/rename via `MCP`, `HTTP`, and `Linux FUSE` (`EROFS` / `PermissionDenied`) with zero upper mutations.
  - Ensure all daemon blocking `.pfs` operations run via `DaemonState.dispatcher` (zero per-workspace thread pools, `CONSTITUTION.md` Article 1 §5).

## Dependencies and Coordination

- **Blocked by:** `T0003` (multi-granularity `.pfs` export/verify/restore), `T0004` (`PortableImageLower` + overlay), `T0005` (`NativeBackup`).
- **Blocks:** `T0007` (Stage 3 & P0 exit gate tests CLI and daemon `.pfs` surfaces).
- **Coordination risks:** Touches `crates/fs-cli` and `crates/fs-server`; execute only after `T0003`–`T0005` stabilize `fs-image` APIs.

## Acceptance

- [x] `fs-cli` supports `image {export, verify, inspect, restore, mount}` and `backup {create, verify, restore}` in both human-readable and `--json` modes with accurate exit codes.
- [x] `fs-server` registers and serves both read-only `.pfs` `Lazy Mount` workspaces and `OverlayLowerSpec::PortableImage` writable overlays across `MCP` (`stdio` & Streamable HTTP), `HTTP`, and `Linux FUSE` (`INV-013`).
- [x] Write attempts against read-only `.pfs` workspaces fail cleanly across `MCP`, `HTTP`, and `Linux FUSE` without mutating upper storage; writable `.pfs` overlays support `Extent Copy-up` and `BranchEpoch` `ESTALE` rollback (`INV-029`).
- [x] Existing Stage 1 & Stage 2 CLI/server tests remain green.

## Out of Scope

- macOS `macFUSE`/NFS and Windows `WinFsp` kernel mount adapters (P1).
