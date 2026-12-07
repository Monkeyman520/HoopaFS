# Prototype G: Portable Image (`work.pfs`), 64 KiB BLAKE3 Merkle Tree, and Lazy Mount

**Ticket ID:** T0008
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Build and validate the `work.pfs` Portable Image binary format with a 64 KiB-granularity BLAKE3 Merkle tree and random access index supporting `O(log N)` verified `Lazy Mount`, layered Writable Managed Overlay, multi-repo `.git` export/restore diagnostics, and strict malformed-input rejection.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-image`)
- `prototypes/proto-image/` (`format`, `merkle`, `exporter`, `lazy_mount`, `overlay_layer`, `diagnostics`, `fuzz_inputs`, `benches`)

## Approach

- Define `work.pfs` layout: `Header` (Magic, Format Version, Required/Optional Feature Flags) -> `Manifest` -> `Logical Metadata` -> `Data Segments` -> `BLAKE3 Merkle Tree (64 KiB blocks) & Random Access Index` -> `Footer / Integrity Root`.
- Implement `PortableImageReader` for RO `Lazy Mount`: verify only `Header`/`Manifest`/`Index` on open, serve bounded random reads by fetching requested blocks and verifying BLAKE3 Merkle inclusion proofs in `O(log N)` without pre-mount full decompression or full-file scanning (`INV-026`, `INV-031`).
- Layer Prototype C's Writable Managed Overlay (`T0004`) over RO `Lazy Mount`, ensuring the overlay never mutates `work.pfs` and is never falsely flagged self-contained before full materialization.
- Validate export/restore of multi-repository `.git` trees (`.git`, pack/index, uncommitted/untracked files, executable bit, symlinks) (`INV-014`) plus explicit diagnostics for `git worktree`, `alternates`, `LFS`, and cross-platform naming limits (`INV-018`).
- Test rejection of single-byte block tampering, unknown required feature flags, integer overflows, decompression bombs, reference cycles, and path escapes; benchmark cold mount latency, first-file read latency, bytes-read ratio, and peak RAM (`64–256 MiB` decision tier).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`PortableImageReader` seam & harness), `T0004` (Overlay / Extent copy-up contracts).
- **Blocks:** `T0010` (Freeze Gate).
- **Coordination risks:** Ensure `work.pfs` header feature-flag rules and error variants match `ADR-0006` so Phase 3 format specs inherit validated boundaries.

## Acceptance

- [ ] Flipping any byte in a 64 KiB data block is immediately detected during `O(log N)` random `Lazy Mount` reads without scanning unread blocks (`INV-026`, `INV-031`).
- [ ] Malformed inputs (unknown required feature flags, path traversal `..`/escape, integer overflow lengths, decompression ratio bombs, reference loops) are rejected cleanly without panic or unbounded memory allocation.
- [ ] Multi-repo `.git` export -> restore round-trips identically (`INV-014`) and emits explicit diagnostics when encountering `worktree`, `alternates`, `LFS`, or platform filename conflicts (`INV-018`).
- [ ] Benchmark outputs cold-mount latency, first-file read latency, bytes-read ratio, and peak RSS for `CI Fast` and `Decision` (`64–256 MiB`) images.

## Out of Scope

- Full Portable Image AEAD encryption (`SEC-012`), incremental delta images (`IMG-013`), or live S3 HTTP Range Read (`IMG-014`, covered via local offset simulation).
