# Prototype E: Handle Fast Path, Vectored IO, and WSL2 Linux FUSE Comparison

**Ticket ID:** T0007
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Validate the `Handle + Offset` fast data path and Vectored IO (`readv`/`writev`) enforcing security, `BranchEpoch`, quota, and dirty-state coherence (`INV-021`), benchmarked cross-platform on Windows against Native OS file IO and verified with real Linux FUSE (`fuser` vs `fuse3`) in WSL2.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-io`)
- `prototypes/proto-io/` (`handle_fast_path`, `vectored_io`, `benches`, and `#[cfg(target_os = "linux")] fuse_adapter`)

## Approach

- Implement `HandleFastPath` (`open` resolves path/namespace/capabilities once; subsequent `read_at`, `write_at`, `read_into`, `batch_stat`, and Vectored IO `readv`/`writev` with `bytes::Bytes`) reading/writing Prototype C extents and shared Dirty Buffers while enforcing `BranchEpoch` (`ESTALE` from `T0005`), capability revocation, `Namespace` bounds (`INV-011`, `INV-012`), and `DualTrackQuota` (`INV-021`).
- Run Windows-native benchmarks comparing Handle Fast Path vs Vectored IO vs path-resolving VFS vs host Native OS file IO (measuring latency, CPU cycles/time, syscall count, and buffer-copy bytes).
- Gate Linux FUSE adapter prototypes (`fuser` vs `fuse3`) behind `#[cfg(target_os = "linux")]` implementing `Strict Coherence` (default), `Balanced`, and `Exclusive Mount`, plus kernel cache invalidation hooks on `Rollback` (`ESTALE`) and cross-protocol visibility tests (`INV-013`), and verify in WSL2 (`archlinux`).

## Dependencies and Coordination

- **Blocked by:** `T0004` (Prototype C extent/dirty-buffer layout), `T0005` (Prototype F `BranchEpoch` `ESTALE` & invalidation hooks).
- **Blocks:** `T0010` (Freeze Gate).
- **Coordination risks:** Windows cannot mount Linux FUSE; `#[cfg(target_os = "linux")]` ensures `cargo test` stays green on Windows while WSL2 runs real FUSE mount tests and benchmarks.

## Acceptance

- [x] Windows-native tests prove `HandleFastPath` and `readv`/`writev` enforce capability revocation, `Namespace` containment, `DualTrackQuota`, and `ESTALE` on rolled-back handles with zero bypasses (`INV-011`, `INV-012`, `INV-021`, `INV-029`).
- [x] Windows benchmark outputs comparative JSON + Markdown telemetry (latency, CPU, syscalls, copy bytes) for Handle Fast Path, Vectored IO, path-VFS, and host Native OS FS.
- [x] Under WSL2 (`archlinux`), `#[cfg(target_os = "linux")]` FUSE tests pass for `Strict Coherence` cross-protocol visibility and `Rollback` FUSE invalidation (`INV-013`, `INV-029`), and compare `fuser` vs `fuse3` throughput/latency.

## Out of Scope

- `FUSE_PASSTHROUGH` (P1/P2), `io_uring`, registered buffers, macFUSE, or WinFsp mounts.
