# Freeze Portable Image (64 KiB BLAKE3 Merkle), Recovery/GC Contracts, Remote Bounds, and Linux FUSE Gap

**Status:** Proposed
**Date:** 2026-12-07

## Context

Prototypes E, F, G, and H (`proto-e-decision.md`, `proto-f-faults.md`, `proto-g-decision.md`, `proto-h-decision.md`) validated fast-path IO, crash recovery, portable image verification, and remote transaction bounds:
- **Prototype E (`proto-e-decision.md`):** Initial whole-blob read caused `73.1 OPS/s` on 4 KiB reads of a 16 MiB file. Adding cached segment read handles + `PackSegmentStore::read_blob_range` + `L1 ImmutableBlobCache` achieved **`2,371,916.5 OPS/s`** (`P50 = 0.4 us`) on L1 cache hits and **`266,315.1 OPS/s`** (`P50 = 3.2 us`) on uncached range reads vs `337,342.1 OPS/s` (`P50 = 2.7 us`) on `Native-OS-FileHandle`, with zero path resolutions and full `ESTALE`/quota/capability checks. However, WSL2 `archlinux` lacked `cargo` and `/usr/include/fuse3/fuse.h`, leaving live Linux kernel FUSE comparison (`fuser` vs `fuse3`) unexecuted.
- **Prototype F (`proto-f-faults.md`):** `250` seeded crash iterations verified `0` Data-First violations, `86` orphans cleaned, `16/16` silent bit-flips detected, `0` GC reachable objects lost, `20` resurrection blocks, `0` `ReaderPin` compaction violations, `ENOSPC` reserve forward progress, same-epoch open-unlinked handles (`INV-008`), and Rollback `ESTALE` + dirty buffer discard (`INV-029`).
- **Prototype G (`proto-g-decision.md`):** `64 MiB` `work.pfs` cold `Lazy Mount` took `P50 = 2.20 ms` (`bytes_read_ratio = 0.00`), verified `128` random 4 KiB reads at `9,192.1 OPS/s` (`P50 = 81.2 us`), and rejected 1-byte block tampering, unknown required feature flags, `../` path escapes, and header length bombs.
- **Prototype H (`proto-h-decision.md`):** Verified `Unknown` dropped-response resolution via `OperationId` (`INV-024`), stale-lease fencing, bounded `MutationPlan` caps, and explicit `CapabilityUnsupported` rejection (`INV-025`).

## Decision

1. **Freeze Fast Data Path Architecture:** `HandleFastPath` MUST combine cached segment range-reads (`read_blob_range`) + bounded `L1 ImmutableBlobCache` + `Vectored IO` (`bytes::Bytes`), enforcing `BranchEpoch` (`ESTALE`), `Namespace` bounds, capability revocation, and `DualTrackQuota` on every handle call. Never read whole multi-megabyte blobs to satisfy small uncached `read_at`/`readv` offsets.
2. **Freeze Recovery, GC & Rollback Contracts:** Enforce `Data-First, Metadata-Second`, 5-state `Blob` machine (`Staged -> Published -> Retired -> Reclaimable -> Deleted`), `LocationGeneration` + `ReaderPin` compaction, Pool Physical Reserves (`Metadata`/`Maintenance`/`Emergency`), and Rollback `BranchEpoch` `ESTALE` revocation (`INV-008` scoped to same epoch).
3. **Freeze `work.pfs` Portable Image Format & Remote Transaction Contracts:** Freeze `64 KiB` BLAKE3 Merkle Tree `O(log N)` verification for `Lazy Mount` (`INV-026`, `INV-031`), strict header/feature/bounds/path-escape validation, and bounded `MutationPlan` + `OperationId` digest-checked idempotent status lookup for `Unknown` outcomes (`INV-024`).
4. **Linux FUSE Crate Lock Completed via Follow-up [ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md):** Initially deferred (`needs-verification` on Windows-only run), live WSL2 `archlinux` (`rustc 1.97.1`, `fuse3 3.18.3`) verification subsequently benchmarked `fuser` vs `fuse3` and froze **`fuser`** with **`Strict Coherence`** default in [ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md).

## Consequences

- Phase 1 (`fs-core`, `fs-storage`, `fs-image`) can proceed immediately on Windows/macOS/Linux core with frozen metadata, Pack/Live Image, GC, Rollback, `work.pfs`, and Handle Fast Path contracts.
- Phase 2 Linux FUSE integration (`fs-platform/linux`) is unblocked under [ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md), using **`fuser`** behind `#[cfg(target_os = "linux")]` with `Strict Coherence` (`FOPEN_DIRECT_IO`) default and `ESTALE` rollback invalidation.
