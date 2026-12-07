# Embedded Rust Native SDK API and `fs-cli`

**Ticket ID:** T0008
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Deliver the daemon-free Rust Native SDK entrypoints (`fs-core` + `fs-storage` static builder) and the embedded `fs-cli` binary exposing Pool, Volume, Branch, Snapshot, Ephemeral Checkpoint, Filesystem, Batch, Watch, and Maintenance commands with `--json` output.

## Affected Surfaces

- `crates/fs-core/src/lib.rs` & `crates/fs-storage/src/lib.rs` — Clean public embedded API facade (`PoolBuilder`, `FilesystemProfile`, `Volume`, `Branch`, `Workspace`, `Session`, `Handle`).
- `crates/fs-cli/` (`main.rs`, `commands/{pool,vol,branch,snap,checkpoint,fs,batch,watch,gc,compact,scrub}.rs`).

## Approach

- Assemble concrete `fs-storage` backends (`Memory`, `Route D + Pack`, `Route C + Pack`, `DualRegionContainer` `work.img`, `redb` `ST-005`, `LocalDir`) statically in `fs-cli` and an ergonomic `fs-storage::open_pool` helper for Rust callers, with zero Daemon/HTTP/MCP/FUSE dependencies ([ADR-0001](../../adr/0001-core-architecture-and-module-boundaries.md)).
- Support `fs-cli` subcommands (`pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, `scrub`) with human-readable and `--json` machine output, surfacing clear diagnostics and non-zero exit codes on `PoolLock` contention, `ESTALE`, `ENOTSUP`, `ENOSPC`, `CapabilityUnsupported`, and `IncompatibleFormat`.

## Dependencies and Coordination

- **Blocked by:** `T0006`, `T0007` (wraps the complete filesystem, versioning, AI primitive, and maintenance capabilities).
- **Blocks:** `T0009` (final Stage 1 exit gate exercises both the Rust Native API and `fs-cli` end-to-end).
- **Coordination risks:** Avoid leaking internal `redb` or `fs-storage` concrete types into `fs-core` public signatures (`CONSTITUTION` Art. 1 §2).

## Acceptance

- [x] An external integration test embeds `fs-core` + `fs-storage` directly in Rust without spawning a daemon or Tokio runtime and runs full `pool -> vol -> branch -> workspace -> open/readv/writev -> snap/rollback -> gc` workflows.
- [x] `fs-cli` executes `pool`, `vol`, `branch`, `snap`, `checkpoint`, `fs`, `batch`, `watch`, `gc`, `compact`, and `scrub` (including `--json`) across `Route D + Pack`, `Route C + Pack`, `DualRegionContainer`, and `redb ST-005` pools.
- [x] `fs-cli` fails cleanly with an explicit lock error when targeting a pool locked by another writer process, and surfaces `ESTALE` / `ENOTSUP` / `ENOSPC` clearly.

## Out of Scope

- `fs-server` (`MCP`, `HTTP`, daemon mode), Linux `FUSE`, and `work.pfs` CLI commands (`Stage 2` / `Stage 3`).
