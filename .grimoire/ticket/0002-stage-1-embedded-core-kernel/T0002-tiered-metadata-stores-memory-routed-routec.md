# Tiered Metadata Stores: Memory, Route D (Arc Tree + WAL), and Route C (redb)

**Ticket ID:** T0002
**Source:** [0002-stage-1-embedded-core-kernel.md](../../spec/0002-stage-1-embedded-core-kernel.md)
**Status:** Done

## Goal

Implement all three frozen `MetadataStore` engines in `fs-storage` (`Memory`, `Route D` `Arc` persistent B-Tree + sequential `CRC32C` WAL + Checkpoint, and `Route C` `redb` Mutable Head + Snapshot Index + bounded flattening) selectable statically per `StoragePool` / `FilesystemProfile`.

## Affected Surfaces

- `crates/fs-storage/src/metadata/` (`memory.rs`, `route_d.rs`, `route_c.rs`, `mod.rs`).
- Logical index schemas: `Inode`, `Dentry` (`parent_inode + name` range order + stable cookie), `Extent`, `Xattr` (reserved schema), `Branch`, `Snapshot`, `Commit`, `ObjectIndex`, `RetentionIndex`, `MaintenanceIndex`, and `OperationId` status cache.

## Approach

- **Memory:** Non-durable in-memory B-Tree/structural-sharing map explicitly advertising `Capability { durable: false, .. }`.
- **Route D (Primary, [ADR-0008](../../adr/0008-freeze-tiered-metadata-engine.md)):** `Arc` path-copied persistent B-Tree + binary-framed sequential `CRC32C` WAL (`FMT-001` headers) + periodic Checkpoint snapshots + WAL truncation + RAM budget telemetry (bytes/inode, bytes/branch).
- **Route C (Beyond-RAM Fallback, [ADR-0008](../../adr/0008-freeze-tiered-metadata-engine.md)):** `Mutable Head + Snapshot Index` backed by `redb` with bounded snapshot-chain flattening so deep branch chains do not suffer unbounded read amplification (`134x`).
- Enforce segmented batch ID allocation to avoid global counter hotspots.

## Dependencies and Coordination

- **Blocked by:** `T0001` (requires `MetadataStore` trait, `FMT-001` headers, `DurabilityDevice`, and core IDs).
- **Blocks:** `T0004` (`TxgCoordinator` commits `MutationPlan`s across these stores).
- **Coordination risks:** Runs in parallel with `T0003`; confine edits to `crates/fs-storage/src/metadata/` and its shared tests.

## Acceptance

- [x] Identical `MetadataStore` conformance suite passes across `Memory`, `Route D`, and `Route C`: point lookup, range `readdir` with stable cookie, multi-branch CoW isolation, `OperationId` status lookup, and fine-grained conflict detection.
- [x] `Route D` recovers cleanly from partial/torn trailing WAL frames (`CRC32C` check) and checkpoint + WAL replay without losing prior synced prefixes; `FMT-001` unknown `incompat_features` are rejected.
- [x] `Route C` flattens deep snapshot chains within configured depth bounds and reopens durably across simulated restarts.
- [x] `Route D` exposes accurate RAM footprint metrics (`bytes_used`, `inodes`, `branches`) for pool budgeting.

## Out of Scope

- Online hot-to-cold `Volume` migration between `Route D` and `Route C` at runtime ([ADR-0012](../../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md)).
