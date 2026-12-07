# CoW Dual-Track Quota, AI Agent Primitives, and Unified Handle Fast Path

**Status:** Accepted
**Date:** 2026-12-07

## Context

AI Agent and multi-workspace CoW workloads break traditional single-number quotas: deleting shared CoW files or billing shared ancestor blobs distorts billing across workspaces, while full `fsync` durable snapshots per agent tool turn add unacceptable latency. Conversely, naive file-by-file MCP edits lack multi-file atomicity (`INV-030`) and handle fast paths risk bypassing security, epoch, or quota checks (`INV-021`). (v0.3 ADR-035, ADR-044, ADR-056, ADR-068, ADR-069; CONSTITUTION Articles 3 & 4).

## Decision

1. **CoW `DualTrackQuota`:** Split quota accounting into two independent tracks:
   - `Workspace Logical Quota`: `O(1)` incremental visible logical byte size and inode count per branch/workspace.
   - `Exclusive Write Budget`: newly allocated, un-reclaimed physical `Blob` bytes charged to the writing workspace, isolated from deletions of shared CoW blocks.
2. **P0 AI Agent Core Primitives:**
   - `EphemeralTurnCheckpoint` (`VER-013`): in-memory / unflushed-WAL checkpoint bypassing `fsync` for millisecond rollback or promotion to durable `Snapshot`.
   - `apply_batch` (`FS-017`): single-transaction multi-file atomic write/patch/rename/delete satisfying all-or-nothing semantics (`INV-030`).
   - Basic `watch_commits` (`EVT-001`): bounded ordered commit feed returning `Resync Required` on cursor expiration or rollback (`INV-027`).
3. **Unified Handle-Based Fast Data Path:** `open` resolves path, namespace root, and capability authorization once; subsequent `read_at`/`write_at`/`read_into`, `batch_stat`, and Vectored IO (`readv`/`writev` with `bytes::Bytes`) operate on `Handle + Offset` while still enforcing `BranchEpoch`, capability revocation, `DualTrackQuota`, and shared `Dirty Buffer` coherence (`INV-011`, `INV-012`, `INV-021`). Linux `FUSE_PASSTHROUGH` is reserved as a P1/P2 read-only extension point.

## Consequences

- Prevents CoW quota drift and gives AI Agents sub-millisecond turn checkpoints and atomic multi-file mutations without sacrificing crash boundaries.
- Keeps fast-path IO free of repeated full-path resolution while closing all security/coherence bypasses.
- Validated in Stage 0B via Prototype D (Agent fork/checkpoint/batch/quota) and Prototype E (Handle/Vectored IO & FUSE).
