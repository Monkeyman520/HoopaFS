# Linux `FUSE_PASSTHROUGH` and Cross-Platform `RegisteredBufferPool` / `IoSubmissionRing` (`IO-003`)

**Ticket ID:** T0006
**Source:** [Spec 0007](../../spec/0007-stage-6-remote-storage-and-advanced-optimization.md) (Req 7), [ADR-0017](../../adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
**Status:** Done

## Goal

Activate Linux 6.9+ read-only `FUSE_PASSTHROUGH` in `crates/fs-platform/src/fuse/` (`Opportunistic` fallback vs `Required` fail-closed per `INV-025`) with open-time `INV-021` checks and `BranchEpoch` rollback invalidation (`INV-029`), and implement cross-platform `IO-003` (`RegisteredBufferPool` + bounded batched `IoSubmissionRing` on `HandleFastPath`, keeping Linux `io_uring` strictly as an optional profiling-gated seam).

## Affected Surfaces

- `crates/fs-platform/src/fuse/coherence.rs` & `linux.rs`: Replace the P0 `FUSE_PASSTHROUGH` stub with `FusePassthroughMode` (`Disabled`, `Opportunistic`, `Required`), upfront Linux kernel/libfuse passthrough capability probing, eligibility guards (read-only, contiguous, unencrypted, uncompressed immutable backing file descriptor), `fuser` backing-fd registration at `open`, and `BranchEpoch` / `Notifier` invalidation on `Rollback` (`INV-029`).
- `crates/fs-core/src/io/ring.rs` (and `crates/fs-core/src/io/handle.rs`): Implement `RegisteredBufferPool` (pre-allocated aligned reusable buffer slots) and bounded `IoSubmissionRing` executing batched `IoOp`s through `HandleFastPath` while preserving `CapabilitySet`, `DualTrackQuota`, `BranchEpoch`, dirty buffer coherence (`INV-021`), and `ReaderPin`.
- `crates/fs-platform/src/io_uring.rs` (optional feature/cfg-gated seam): Define a minimal, profiling-gated `IoUringAdapter` trait seam for future/benchmark comparison without making `io_uring` mandatory on Linux or cross-platform builds (`CONSTITUTION.md` Article 4.2).

## Approach

- Enforce `FUSE_PASSTHROUGH` eligibility strictly per-file at `open()`: files that are writable, sparse/fragmented across non-contiguous extents, encrypted, compressed, or backed by non-fd remote objects stay on the standard `HandleFastPath` FUSE path while eligible immutable files register a kernel backing fd.
- Never allow `RegisteredBufferPool` or `IoSubmissionRing` to bypass `HandleRegistry::validate_handle` (`INV-021`, `INV-029`) or `DualTrackQuota` pre-reservation; enforce bounded ring depth (`CONSTITUTION.md` Article 1.5).

## Dependencies and Coordination

- **Blocked by:** `T0001` (`RegisteredBufferPool`, `IoSubmissionRing`, and `FusePassthroughMode` contracts).
- **Blocks:** `T0008` (daemon/CLI integration) and `T0009` (throughput/copy & WSL2 kernel passthrough verification).
- **Coordination risks:** Coordinate `crates/fs-platform` module exports away from `T0005` (`nfs/`).

## Acceptance

- [ ] On Linux (`WSL2 archlinux`), `FusePassthroughConfig` probes kernel support honestly: `Required` returns `CapabilityUnsupported` (`INV-025`) when unavailable, `Opportunistic` falls back transparently, ineligible (encrypted/compressed/RW) files stay off passthrough, and `Rollback` triggers `ESTALE` (`INV-029`).
- [ ] Cross-platform `RegisteredBufferPool` + `IoSubmissionRing` executes batched reads/writes through `HandleFastPath`, enforces `DualTrackQuota` mid-batch (`QuotaExceeded`), rejects stale epochs (`StaleEpoch`, `INV-021`/`INV-029`), and measurably reduces heap allocations/buffer copies vs unbuffered reads.
- [ ] Windows and non-Linux builds compile cleanly without `fuser` or `io_uring` dependencies.

## Out of Scope

- Read-write `FUSE_PASSTHROUGH` on mutable files and mandatory `io_uring` production execution (`CONSTITUTION.md` Article 4.2).
