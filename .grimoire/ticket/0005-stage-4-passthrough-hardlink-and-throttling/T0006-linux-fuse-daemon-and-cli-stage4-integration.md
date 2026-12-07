# `Linux FUSE`, `fs-server` (`Passthrough` + Async `Throttle`), and `fs-cli` Stage 4 Integration

**Ticket ID:** T0006
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Wire Stage 4 capabilities across all user-facing and protocol surfaces: `Linux FUSE` (`link`, `fallocate`, `lseek`, `*xattr`, `flock`/`getlk`/`setlk`, `FS-015` `mmap` under `Balanced`/`Exclusive` & `Strict Coherence` capability probe), `fs-server` (`WorkspaceRegistry::create_passthrough`, HTTP/MCP endpoints, and bounded async `Throttle(deadline)`), and `fs-cli`.

## Affected Surfaces

- `crates/fs-platform/src/fuse/linux.rs` & `crates/fs-platform/src/fuse/coherence.rs` — implement `fuser::Filesystem` callbacks for `link`, `fallocate` (punch hole / allocate), `lseek` (`SEEK_DATA`/`SEEK_HOLE`), `getxattr`/`setxattr`/`listxattr`/`removexattr`, `flock`, `getlk`/`setlk`, and `mmap` capability validation (`Balanced`/`Exclusive` page-cache `mmap` vs `StrictCoherence` `FUSE_DIRECT_IO_ALLOW_MMAP` probe, failing honestly with `ENODEV`/`CapabilityUnsupported` when unsupported, `INV-025`); map `FsError::RateLimited`/`WouldBlock` -> `libc::EAGAIN` and `TooManyLinks` -> `libc::EMLINK`; return accurate `blocks` in `FileAttr` (`FS-012`).
- `crates/fs-server/src/workspace_registry.rs` — add `CreatePassthroughWorkspaceReq`, `WorkspaceRegistry::create_passthrough`, and `IoThrottle` workspace registration; attach `ContainmentPolicy` and expose `ContainmentLevel` in `WorkspaceSummary`.
- `crates/fs-server/src/http/` & `crates/fs-server/src/mcp/` — expose Passthrough workspace creation/inspection, `link`, `punch_hole`, `xattr` CRUD, and `IoThrottle` policy configuration/telemetry; implement optional bounded async `Throttle(deadline)` wait wrapper over `IoThrottle` in async handlers (mapping timeout / `RateLimited` to HTTP `429 Too Many Requests` / structured MCP error).
- `crates/fs-cli/src/` — add CLI subcommands/flags for `passthrough` workspace mount/ops, `link`, `punch-hole`, `xattr {get,set,list,rm}`, and `--throttle-{read,write,total}-{iops,bps}` / `--burst` (`--json` parity).

## Approach

- Keep `StandaloneDaemon`'s single-authoritative-`HoopaCore` invariant intact (`CONSTITUTION.md` Article 1 §3) while managing `PassthroughProvider` workspaces inside `WorkspaceRegistry` under the same bounded blocking executor, `CapabilityRegistry`, `DualTrackQuota`, and `IoThrottle`.
- In `Linux FUSE`, ensure `link` updates `known_inodes` / `known_entries`, `nlink` propagates in `FileAttr`, and `BranchEpoch` rollback invalidation releases any FUSE-held advisory locks cleanly (`INV-029`).
- In `fs-server` async handlers, only use `Throttle(deadline)` when configured on the workspace/route; never sleep inside `HandleFastPath` or `fuser` synchronous threads.

## Dependencies and Coordination

- **Blocked by:** `T0002`, `T0003`, `T0004`, `T0005`.
- **Blocks:** `T0007`.
- **Coordination risks:** Touches shared server/CLI routing files; sequence strictly after `T0002`–`T0005` settle.

## Acceptance

- [x] `Linux FUSE` (`fuser`, tested in WSL2 `archlinux`) passes `ln` (`link`), `fallocate -p` (`punch_hole`), `lseek(SEEK_DATA/SEEK_HOLE)`, `setfattr`/`getfattr`, `flock`/`fcntl` locks, `mmap` (`Balanced`/`Exclusive` RW vs honest `StrictCoherence` probe), and `Passthrough` mounts.
- [x] `fs-server` exposes `Passthrough` workspaces, hardlink/sparse/xattr APIs, `ContainmentLevel` metadata, and bounded async `Throttle(deadline)` (`429` / `RateLimited` on deadline expiry) across `HTTP` and `MCP` while enforcing `CapabilityToken` auth (`INV-013`, `INV-021`).
- [x] `fs-cli` supports `passthrough`, `link`, `punch-hole`, `xattr`, and throttle flags with clean human and `--json` outputs.

## Out of Scope

- `FUSE_PASSTHROUGH` backing-fd kernel optimization (Phase 5).
- Full POSIX ACL evaluation in FUSE/HTTP/MCP.
