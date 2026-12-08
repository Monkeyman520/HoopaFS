# T0008: `fs-server` HTTP Sync, Push Change Feed (SSE/MCP), Audit/Crypto/Merge Endpoints, and `fs-cli` Integration

**Status:** Done
**Track:** Convergence (`fs-server` & `fs-cli`)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0013](../../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`StandaloneDaemon` (`fs-server`) and `fs-cli` expose Stage 5 capabilities end-to-end: HTTP chunked resumable sync endpoints + `HttpSyncTransport`, P1 `ChangeFeed` push subscriptions over HTTP SSE and MCP notifications, encrypted `.pfs`/Live Image unlock & key-slot management, audit log queries, diff/staged-merge control, and desktop mount/sandbox CLI & daemon integration.

## Scope & Files

- `crates/fs-server/Cargo.toml` & `crates/fs-server/src/state.rs` — add `fs-crypto`, `fs-sync` dependencies; attach `AuditSink`, `SyncEngine`, `MergeEngine`, and `ChangeFeedHub` subscriptions onto `DaemonState` (keeping `BlockingDispatcher` bounded for blocking crypto/sync/IO work per `CONSTITUTION.md` Article 1.5).
- `crates/fs-server/src/http/sync_plane.rs` & `crates/fs-server/src/http/{mod,control_plane}.rs` — add authenticated `CapabilityToken` HTTP endpoints:
  - Resumable chunked sync (`POST /v1/sync/negotiate`, `POST /v1/sync/blobs/missing`, `PUT /v1/sync/blobs/:id` / chunked delta upload, `POST /v1/sync/publish`, `GET /v1/sync/checkpoints/:id`) + `HttpSyncTransport` client in `fs-sync` or `fs-server`;
  - HTTP `SSE` push endpoint (`GET /v1/branches/:id/feed/stream?from_seq=...&prefix=...`) emitting `ChangeFeedEntry` and explicit `ResyncRequired` events (`EVT-001`, `INV-027`);
  - Branch/Snapshot Diff (`GET /v1/diff`), Staged Merge (`POST /v1/merge/begin`, `GET /v1/merge/:id`, `POST /v1/merge/:id/resolve`, `POST /v1/merge/:id/commit`, `POST /v1/merge/:id/abort`), KeySlot/Audit (`POST /v1/crypto/unlock`, `POST /v1/crypto/slots/rotate`, `GET /v1/audit/events`), and Desktop Mount (`WinFsp`/`NFSv3`/`macFUSE`) controls.
- `crates/fs-server/src/mcp/{tools,protocol,transport}.rs` — expose MCP tools for diff, staged merge, sync trigger/status, audit query, and P1 `ChangeFeed` push notifications (`notifications/hoopafs/change_feed` / Streamable HTTP SSE) including `ResyncRequired`.
- `crates/fs-server/src/mount_mgr.rs` (extending `fuse_mgr.rs`) — unify `FuserMount` and `DesktopMountAdapter` lifecycle + `BranchEpoch` invalidation + `AuditSink` events.
- `crates/fs-cli/Cargo.toml` & `crates/fs-cli/src/{lib,main}.rs` — add CLI subcommands for:
  - `.pfs` / Live Image encryption (`--encrypt`, `--cipher`, `--key-provider`, `key rotate`, `audit tail/verify`);
  - `sync push/pull` (local pool & remote HTTP daemon URL, `--incremental`, `--delta fastcdc|rsync`, `--resume`, `--rate-limit`);
  - `diff`, `merge begin/status/resolve/commit/abort`;
  - `feed subscribe` (streaming commits & `ResyncRequired`);
  - `mount winfsp|nfs|macfuse` and `sandbox run` across desktop platforms.

## Approach

- Enforce `CapabilityToken` authorization and `Workspace` / `Branch` scoping across all new HTTP sync, SSE, merge, key-slot, audit, and mount endpoints (`INV-011`, `INV-021`).
- Route blocking `Argon2id`/AEAD/storage/sync calls through `BlockingDispatcher` so `Tokio` async HTTP/SSE worker threads never block (`CONSTITUTION.md` Article 1.5).

## Dependencies and Coordination

- **Blocked by:** `T0003`, `T0004`, `T0006`, `T0007`.
- **Blocks:** `T0009`.
- **Coordination risks:** Touches `fs-server` and `fs-cli`; runs only after Stage 5A (`T0003`, `T0004`) and Stage 5B (`T0006`, `T0007`) engines are stable.

## Acceptance

- [ ] `cargo test -p fs-server` verifies HTTP chunked sync roundtrip (`HttpSyncTransport` <-> `fs-server`) with capability auth, checkpoint resume, and `INV-015` divergence rejection.
- [ ] `cargo test -p fs-server` verifies HTTP SSE and MCP `ChangeFeed` push streams deliver filtered commits and emit `ResyncRequired` on subscriber overflow or `BranchEpoch` rollback (`INV-027`, `INV-029`).
- [ ] `cargo test -p fs-server` verifies Diff, Staged Merge CRUD, encrypted `.pfs`/Live Image unlock/rotation, `AuditEvent` queries, and `DesktopMount` capability reporting (`INV-025`).
- [ ] `cargo test -p fs-cli` verifies new Stage 5 CLI command parsing and end-to-end local CLI workflows (encrypted `.pfs`, diff/merge, local sync, audit verify).

## Out of Scope

- Full Stage 5 multi-node fault-injection/adversarial Exit Gate (`T0009`).
