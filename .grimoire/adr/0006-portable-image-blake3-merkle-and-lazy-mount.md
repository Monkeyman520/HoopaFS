# Portable Image BLAKE3 Merkle Tree, Lazy Mount, and Single-File Dual-Mode

**Status:** Accepted
**Date:** 2026-12-07

## Context

Portable workspaces (`work.pfs`) carrying multi-repository `.git` trees and datasets must support instant read-only mounting (`Lazy Mount`) and future remote range reads without pre-mount full decompression or full-file verification scans, while immediately detecting tampered or corrupted blocks (`INV-026`, `INV-031`). Meanwhile, single-file `LiveImage` (`work.img`) under `redb` risks writer lock contention if large build artifacts bypass size thresholds (v0.3 ADR-025–029, ADR-049, ADR-062, ADR-065, ADR-066; CONSTITUTION Article 3).

## Decision

1. **`PortableImage` (`work.pfs`) Structure & BLAKE3 Merkle Tree:** Self-contained portable images organize into `Header` (Magic, Format Version, Required/Optional Feature Flags, Crypto Bootstrap) -> `Manifest` -> `Logical Metadata` -> `Data Segments` -> `BLAKE3 Merkle Tree & Random Access Index` (64 KiB block granularity candidate) -> `Footer / Integrity Root`.
2. **`Lazy Mount` with `O(log N)` Verification:** Mounting reads only verified Header, Manifest, and Index; subsequent random reads fetch bounded chunks and verify BLAKE3 Merkle inclusion proofs in `O(log N)` per 64 KiB block (`INV-026`, `INV-031`). Writable usage layers a `Managed Overlay` above the immutable image without mutating the image or marking the overlay self-contained until materialized.
3. **Format Safety & Git Diagnostics:** Readers MUST reject unknown required feature flags, integer overflows, decompression bombs, reference cycles, and path escapes (`INV-012`, `INV-026`), and emit explicit diagnostics for external Git dependencies (`worktree`, `alternates`, `LFS`) or platform incompatibilities (`INV-018`).
4. **Live Image Dual-Candidate Evaluation:** `redb` single-file `LiveImage` enforces a strict inline threshold (16 KiB–64 KiB candidate) and is benchmarked in Stage 0 against a lightweight Dual-Region Single-File Container (metadata region + append blob region).

## Consequences

- Unlocks instant cold-start mounting of large read-only datasets/base environments with cryptographic block integrity shared with future incremental sync.
- Avoids locking `LiveImage` into an unverified `redb` blob strategy prior to Stage 0 Prototype C measurements.
- Requires Stage 0 Prototype G to benchmark cold-mount latency, peak memory, random Merkle read verification, and adversarial/corrupted image rejection.
