# Daemon Cluster Mode, HTTP/MCP, and CLI Stage 7 Integration

**Ticket ID:** T0007
**Source:** [Spec 0008](../../spec/0008-stage-7-distributed-filesystem-evolution.md) (Req 8), [ADR-0018](../../adr/0018-stage-7-distributed-filesystem-evolution.md)
**Status:** Done

## Goal

Wire `crates/fs-cluster` and Stage 7 `crates/fs-sync` capabilities into `fs-storage::builder`, `fs-server` (cluster mode HTTP/MCP endpoints and `HttpClusterTransport` peer router), and `fs-cli` (`cluster`, `lease`, `shard`, `sync bidirectional`, `auto-sync`), while preserving zero Raft/network overhead and full compatibility for Standalone and Embedded pools.

## Affected Surfaces

- `crates/fs-storage/src/builder.rs`: Support Stage 7 cluster backend wiring via configuration flags without imposing `fs-cluster` overhead on standalone pools.
- `crates/fs-server/src/`: Cluster node lifecycle, `HttpClusterTransport` server routes, lease/shard/quorum HTTP + MCP tools, and bidirectional sync / `AutoSyncScheduler` HTTP/MCP endpoints with `CapabilityRegistry` authorization.
- `crates/fs-cli/src/`: Add Stage 7 CLI subcommands (`cluster`, `lease`, `shard`, `sync bidirectional`, `auto-sync`).

## Approach

- Enforce `CapabilityToken` (`VersionAdmin` / admin token) authorization on cluster control, lease revocation, shard management, and bidirectional sync endpoints (`INV-021`).
- Keep Standalone/Embedded `fs-server` and `fs-core` construction completely free of Raft timers or network RPC hops.
- Validate `FilesystemProfile` Stage 7 capabilities upfront via `BackendCapabilities` (`INV-025`).

## Dependencies and Coordination

- **Blocked by:** `T0004`, `T0005`, `T0006`.
- **Blocks:** `T0008`.
- **Coordination risks:** Touches shared builder, server, and CLI registration files; merge after Wave 3 (`T0004`, `T0005`) and Wave 1 (`T0006`) settle their public APIs.

## Acceptance

- [x] Multi-node `fs-server` instances form a cluster over loopback HTTP, handle shard redirects, lease lifecycle, quorum reads/writes, and bidirectional sync via HTTP/MCP.
- [x] `fs-cli` executes `cluster`, `lease`, `shard`, `sync bidirectional`, and `auto-sync` commands end-to-end against running cluster nodes.
- [x] Standalone and Embedded test suites run with zero Raft/network overhead and zero regressions.

## Out of Scope

- Full partition/failover exit-gate harness and Stage 7 verification report (`T0008`).