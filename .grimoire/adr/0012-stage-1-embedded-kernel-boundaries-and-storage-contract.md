# Stage 1 Embedded Kernel Boundaries, Storage Backends, and Invariant Gate

**Status:** Completed
**Date:** 2026-12-07

## Context

Following completion of Stage 0 technology freezes ([ADR-0008](./0008-freeze-tiered-metadata-engine.md)–[ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md)), Stage 1 (Phase 1 · Wave 1) delivers the daemon-free embeddable Rust library and CLI (`fs-core`, `fs-storage`, `fs-cli`) prior to Wave 2 protocol adapters (`MCP`, `Linux FUSE`, `HTTP`) and Stage 3 portable images (`work.pfs`).

Four architectural boundaries required explicit Stage 1 commitment:
1. **Tiered Metadata Delivery Depth:** [ADR-0008](./0008-freeze-tiered-metadata-engine.md) freezes `Route D` (`Arc` persistent B-Tree + sequential `CRC32C` WAL + Checkpoint) as primary and `Route C` (`redb` Mutable Head + Snapshot Index + bounded flattening) as beyond-RAM fallback. Implementing online hot-to-cold live Volume migration between engines in Stage 1 adds cross-engine recovery complexity before the single-engine kernel is proven.
2. **Live Image (`work.img`) Scope:** [ADR-0009](./0009-freeze-pack-live-image-and-layout-thresholds.md) freezes `DualRegionContainer` as primary and retains `redb` single-file (`ST-005`) strictly under a `1 KiB` default / `16 KiB` hard ceiling.
3. **Security/Quota Enforcement & `INV` Gate Partitioning:** [ADR-0005](./0005-dual-track-quota-and-agent-primitives.md) and `CONSTITUTION.md` Article 3 require `HandleFastPath` never to bypass `Namespace` containment, capability authorization, or `DualTrackQuota` (`INV-011`, `INV-012`, `INV-021`). Deferring these checks until Stage 2 protocol integration would leave the embedded `fs-core` API and `fs-cli` unguarded. Meanwhile, cross-protocol FUSE/MCP/HTTP coherence (`INV-013` cross-protocol), Frozen-Lower `Overlay`, and `work.pfs` (`INV-014`, `INV-026`, `INV-031`) belong to Stage 2 and Stage 3.
4. **Single-Writer Process Safety & Format Evolution (`FMT-001`):** `CONSTITUTION.md` Article 1 §3 forbids concurrent direct database/pool writes from multiple processes, and `FMT-001` requires rejecting incompatible on-disk format flags (`INV-025`).

## Decision

1. **Static Tiered `MetadataStore` Selection (Defer Live Migration):** Stage 1 implements all three `MetadataStore` backends in `fs-storage` — `Memory`, `Route D` (`Arc` persistent B-Tree + `CRC32C` WAL + Checkpoint + per-Pool memory-budget telemetry), and `Route C` (`redb` Mutable Head + Snapshot Index + bounded snapshot-chain flattening) — selected statically per `StoragePool` / `FilesystemProfile` (`CFG-001`). Online hot-to-cold Volume migration between `Route D` and `Route C` is deferred to a post-Stage-1 phase.
2. **Dual `LiveImage` (`work.img`) Implementations:** Stage 1 delivers both `DualRegionContainer` (default `work.img` with crash-safe double-buffered Region A superblock/metadata index and Region B append-only blob log) and `redb` single-file (`ST-005`) enforcing `INLINE_THRESHOLD = 1 KiB` default and a `16 KiB` hard ceiling (configurations `> 16 KiB` MUST be rejected).
3. **In-Process Security/Quota Enforcement & Partitioned `INV` Exit Gate:** Stage 1 builds `Workspace` / `Namespace` root containment, `Capability` checks/revocation, `Portability Profile` filename diagnostics (`INV-018`), and `DualTrackQuota` (`Workspace Logical Quota` + `Exclusive Write Budget`) directly into `fs-core` (including `HandleFastPath`). Stage 1's mandatory exit gate covers `INV-001..006`, `INV-008..012`, single-Core multi-session `INV-013`, `INV-018` (filename/portability diagnostics), `INV-019..025`, and `INV-027..030`. Cross-protocol FUSE/MCP/HTTP `INV-013`, Frozen-Lower `Overlay`, and `Linux Sandbox` are deferred to Stage 2; `PortableImage` (`work.pfs`: `INV-014`, `INV-026`, `INV-031`) is deferred to Stage 3; P1 features (`Hardlink FS-009`, `Passthrough`, `SEC-008`, `Sync`, `Merge`, `Full Encryption`) remain excluded per [ADR-0002](./0002-p0-scope-convergence-and-wave-delivery.md).
4. **Exclusive Single-Writer Lock & Unified `FMT-001` Headers:** Every persistent `StoragePool` and `LiveImage` acquires an exclusive OS advisory/file lock on open (failing fast on concurrent multi-process writer attempts), and every persistent container/log format (WAL, Checkpoint, Pack Segment, DualRegion Superblock) writes a versioned `FMT-001` header (`magic`, `format_version`, `compat_features`, `incompat_features`, `ro_compat_features`) that rejects any unknown `incompat_features` bit (`INV-025`).

## Consequences

- `fs-core` remains strictly decoupled from concrete storage/protocol crates ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)) while delivering full safety, quota, and Epoch revocation (`ESTALE`) guarantees to embedded Rust callers and `fs-cli` from day one.
- Supporting all three `MetadataStore` implementations and both `LiveImage` layouts behind shared `fs-core` traits verifies `Capability` honesty (`INV-025`) and `Data-First` vs `Shared Transaction Domain` paths ([ADR-0003](./0003-three-state-model-txg-and-data-first-durability.md)) without locking in online Volume migration risks during Stage 1.
- Stage 2 (`MCP`/`FUSE`/`HTTP` + `Overlay`) and Stage 3 (`work.pfs`) inherit hardened core traits, reserves, GC, and `BranchEpoch` invalidation hooks ([ADR-0004](./0004-rollback-epoch-revocation-and-gc-safety.md), [ADR-0010](./0010-freeze-portable-image-recovery-and-remote-contracts.md)).
