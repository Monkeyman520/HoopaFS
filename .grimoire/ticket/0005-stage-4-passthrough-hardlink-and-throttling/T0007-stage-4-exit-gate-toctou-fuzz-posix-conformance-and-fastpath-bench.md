# Stage 4 Exit Gate: TOCTOU/Symlink Fuzz, POSIX Conformance, and Fast Path Latency Benchmark

**Ticket ID:** T0007
**Source:** [0005-stage-4-passthrough-hardlink-and-throttling.md](../../spec/0005-stage-4-passthrough-hardlink-and-throttling.md)
**Status:** Done

## Goal

Verify every Stage 4 exit condition across **Windows** and **WSL2 `archlinux` Linux** (including real `Linux FUSE`): pass `TOCTOU` & symlink escape fuzzing on `PassthroughProvider`, pass full POSIX extended conformance (`FS-009` + `INV-007`, `FS-012`, `FS-013`, `FS-014`, `FS-015`, `.pfs` roundtrip), and prove `IoThrottle` (`SEC-008`) introduces `<= 3%` (disabled) and `<= 5%` (enabled under-quota) `P50`/`P99` latency regression on synchronous `HandleFastPath`.

## Affected Surfaces

- `tests/Cargo.toml` & `tests/stage4_exit_gate/main.rs` — dedicated Stage 4 exit-gate integration, TOCTOU/symlink fuzzing, and cross-protocol conformance suite.
- `tests/conformance/main.rs` — add `INV-007` and `FS-009`/`FS-012`/`FS-013`/`FS-014` conformance checks across `Managed`, `Overlay`, `Passthrough`, and all 5 metadata stores.
- `crates/fs-core/benches/` or `benchmarks/` — reproducible `--release` `HandleFastPath` (`read_at` / `write_at`) benchmark harness measuring `P50`, `P95`, `P99` across `N >= 3` runs (`BENCHMARK` §1 & §5) for baseline vs throttle-disabled vs throttle-enabled-under-quota.

## Approach

- **TOCTOU & Symlink Fuzzing:** Run seeded multi-threaded stress/fuzz campaigns (`proptest` / randomized concurrent workers) racing directory `rename` + `symlink` target swaps, deep `../` chains, multi-hop symlinks escaping root, `/proc/self/fd` magiclinks (Linux `openat2`), and NTFS junctions/reparse points (Windows) against `PassthroughProvider` and `Linux FUSE`, asserting zero out-of-root reads/writes/links.
- **POSIX Extended Conformance:** Exercise `FS-009` + `INV-007` (including `Overlay` lower hardlink copy-up, unique-inode `DualTrackQuota`, `ScrubEngine`, and `.pfs` export/restore), `FS-012` (`punch_hole`, `SEEK_DATA`/`SEEK_HOLE`, non-hole `blocks`), `FS-013` (xattr CRUD, bounds, `Overlay` copy-up, `.pfs`), `FS-014` (`flock`/`fcntl` conflict + `BranchEpoch` rollback release), and `FS-015` (WSL2 `Linux FUSE` `Balanced`/`Exclusive` `mmap` vs `StrictCoherence` probe).
- **Fast Path Latency Benchmark:** Run `N >= 3` warm-cache `--release` runs comparing unthrottled baseline vs `IoThrottle` disabled (`<= 3%` `P50`/`P99` delta) and `IoThrottle` enabled within quota (`<= 5%` `P50`/`P99` delta), plus burst rejection (`Reject`) and async `Throttle(deadline)` verification, recording OS/CPU/commit metadata per `BENCHMARK` §1.

## Dependencies and Coordination

- **Blocked by:** `T0006` (requires full `PassthroughProvider`, `Managed`/`Overlay` POSIX extensions, `fs-image`, `Linux FUSE`, `fs-server`, and `fs-cli` integration).
- **Blocks:** none (terminal Stage 4 gate).
- **Coordination risks:** Linux-specific `openat2` and `Linux FUSE` `mmap` tests must run inside WSL2 `archlinux` in addition to native Windows `cargo test --workspace`.

## Acceptance

- [x] TOCTOU & symlink fuzz harness passes with zero root-escape reads, writes, or links on both Windows and WSL2 `archlinux` Linux (`openat2` + `Linux FUSE`).
- [x] POSIX extended conformance suite (`FS-009`/`INV-007`, `FS-012`, `FS-013`, `FS-014`, `FS-015`, `.pfs` roundtrip, and `Passthrough` `ENOTSUP` versioning honesty) passes across all providers and protocols (`MCP`, `HTTP`, `CLI`, `Linux FUSE`).
- [x] Fast Path `--release` benchmark (`N >= 3`) records `P50`/`P99` latency regression `<= 3%` (throttling disabled) and `<= 5%` (throttling enabled within quota), with zero `HandleFastPath` blocking on over-limit `Reject`.
- [x] Full workspace regression suite (`cargo test --workspace` on Windows and WSL2 `archlinux`) passes with zero regressions to Stage 1–3 `INV-001`–`INV-031`.

## Out of Scope

- Cross-device sync, three-way merge, S3/OpenDAL, and full encryption (subsequent P1/P2 stages).
