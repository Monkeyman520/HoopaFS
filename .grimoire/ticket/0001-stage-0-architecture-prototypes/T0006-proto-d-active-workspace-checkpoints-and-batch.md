# Prototype D: Active Workspace, Ephemeral Checkpoints, `apply_batch`, and Dual-Track Quota

**Ticket ID:** T0006
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Validate AI Agent workspace isolation and lifecycle primitives: Lazy Fork, persistent vs ephemeral workspaces, `EphemeralTurnCheckpoint` (`VER-013`) sub-millisecond/millisecond rollback and promotion, atomic multi-file `apply_batch` (`FS-017`), basic `watch_commits` (`EVT-001`), and CoW `DualTrackQuota` (`SEC-007`), measuring memory and rollback overhead across 1K forked workspaces.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-workspace`)
- `prototypes/proto-workspace/` (`workspace`, `ephemeral_checkpoint`, `apply_batch`, `change_feed`, `dual_quota`, `benches`)

## Approach

- Build Lazy Fork and persistent/ephemeral `Workspace` lifecycle (`Commit` / `Discard`) atop Prototype A (`T0002`) and Prototype B (`T0003`).
- Implement `EphemeralTurnCheckpoint` (`VER-013`) against `ActiveState` / unflushed WAL (bypassing `fsync`) with `Rollback` and `Promote` (to durable `Snapshot`), explicitly tagging ephemeral checkpoints as non-durable across crash.
- Implement `apply_batch` (`FS-017`) assembling multi-file writes, patches, renames, and deletes into a single `TxgCoordinator` transaction guaranteeing all-or-nothing atomicity on mid-batch conflict or quota failure (`INV-030`).
- Implement basic pull-based `watch_commits` (`EVT-001`) returning ordered commit summaries and `Resync Required` when a cursor overflows or crosses a `Rollback` (`INV-027`).
- Implement `DualTrackQuota` (`Workspace Logical Quota` + `Exclusive Write Budget`) proving shared-CoW deletions do not corrupt exclusive physical write accounting, and benchmark `1K` Agent Fork -> Modify -> Commit/Discard plus per-workspace RAM overhead.

## Dependencies and Coordination

- **Blocked by:** `T0002` (Prototype A `MetadataEngine`), `T0003` (Prototype B `TxgCoordinator` atomic batch commit).
- **Blocks:** `T0010` (Freeze Gate).
- **Coordination risks:** Runs against leading candidate engines from Wave 0A; keep `MetadataEngine` + `TxgCoordinator` generic so multiple engines can be evaluated if Wave 0A yields a tiered candidate set.

## Acceptance

- [ ] `apply_batch` failure (mid-batch conflict, invalid path, or quota exceedance) leaves zero partial file/directory mutations (`INV-030`).
- [ ] `EphemeralTurnCheckpoint` rollback executes without `fsync` and triggers `Resync Required` on stale `watch_commits` cursors (`INV-027`), while `Promote` publishes an immutable durable `Snapshot` (`INV-005`).
- [ ] `DualTrackQuota` tests prove deleting shared base files frees `Workspace Logical Quota` while keeping `Exclusive Write Budget` isolated per writing workspace.
- [ ] `1K` Agent Fork -> Modify -> Commit/Discard benchmark outputs fork latency, checkpoint rollback latency, and per-workspace memory footprint in JSON + Markdown.

## Out of Scope

- Full semantic 3-way merge (`VER-010`/`VER-011`), push streaming subscriptions, or MCP/HTTP server endpoints.
