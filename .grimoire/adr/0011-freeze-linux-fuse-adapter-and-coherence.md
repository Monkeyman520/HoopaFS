# Freeze Linux FUSE Crate (`fuser`), Coherence Modes, and `ESTALE` Invalidation Contract

**Status:** Accepted
**Date:** 2026-12-07

## Context

In [ADR-0010](./0010-freeze-portable-image-recovery-and-remote-contracts.md), the Linux FUSE crate choice (`fuser` vs `fuse3`) and kernel-mode `Strict Coherence` validation were temporarily deferred (`needs-verification`) because the WSL2 `archlinux` environment lacked `rustc` and `libfuse3-dev`.

After installing `rustc 1.97.1`, `fuse3` (`3.18.3` via `pkgconf`), and `/usr/sbin/fusermount3` on WSL2 `archlinux` (`Linux 6.18.58.1-microsoft-standard-WSL2` with `/dev/fuse`), we implemented real kernel-mounted adapters for both `fuser 0.19.0` (`FuserMount`) and `fuse3 0.10.0` (`Fuse3Mount`) in [fuse_linux.rs](../../prototypes/proto-io/src/fuse_linux.rs), backing every POSIX operation (`lookup`, `getattr`, `setattr`, `readdir`, `open`, `read`, `write`, `flush`, `release`) directly with `HandleIoEngine` (`proto-io`) and `PackSegmentStore` (`proto-layout`).

### WSL2 Verification & Benchmark Evidence ([proto-e-linux-fuse-decision.md](../../docs/benchmarks/stage-0/proto-e-linux-fuse-decision.md))

1. **Kernel Functional & Invariant Tests (`cargo test -p proto-io` in WSL2 `archlinux`, 4/4 pass, 0 warnings):**
   - `fuser_strict_coherence_cross_protocol_and_rollback_estale`: Verified `FOPEN_DIRECT_IO` + `ttl=0` propagates Core writes to already-open FUSE file descriptors and FUSE writes back to Core `HandleFastPath` (`INV-013`), and confirmed `Rollback` (`BranchEpoch` bump + `Notifier::inval_inode` / `inc_epoch`) returns `ESTALE` (`libc::ESTALE`) on stale open FUSE file descriptors (`INV-029`) while fresh opens succeed under the new epoch.
   - `fuse3_strict_coherence_cross_protocol_and_rollback_estale`: Verified equivalent `INV-013` and `INV-029` (`ESTALE`) semantics for `fuse3`.
   - `fuser_balanced_mode_active_invalidation_on_rollback`: Verified `Balanced` mode (`250 ms` TTL, kernel page cache enabled) flushes cached pages via `Notifier::inval_inode` on rollback and surfaces `libc::ESTALE` to stale open handles.
2. **Decision-Tier Performance (`Writeback`, 16 MiB file, 2,000 ops, seed `20261207`):**

| Engine / Variant | Workload | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `HandleFastPath-L1Cache-read_into` | `read_4k_flushed` | 1,970,897.7 | 0.4 | 0.8 | 0.9 | 1.3 |
| `HandleFastPath-RangeRead-read_into` | `read_4k_flushed` | 591,548.1 | 1.4 | 2.0 | 9.6 | 36.1 |
| `Native-Linux-FileHandle` | `read_4k_flushed` | 808,563.7 | 1.1 | 1.7 | 3.3 | 16.2 |
| `FUSE-fuser-StrictCoherence` | `read_4k_flushed` | **22,634.4** | **42.2** | **74.5** | **112.7** | **179.6** |
| `FUSE-fuse3-StrictCoherence` | `read_4k_flushed` | 13,242.4 | 62.0 | 123.4 | 214.2 | 839.0 |
| `FUSE-fuser-Balanced` | `read_4k_flushed` | 494,033.4 | 0.7 | 1.3 | 36.3 | 74.1 |
| `FUSE-fuser-ExclusiveMount` | `read_4k_flushed` | **498,261.7** | **0.7** | **1.2** | **34.2** | **84.7** |
| `FUSE-fuse3-ExclusiveMount` | `read_4k_flushed` | 205,890.9 | 0.9 | 36.7 | 81.5 | 174.9 |
| `Core-batch_stat` | `stat_ops` | 4,693,392.4 | 0.2 | 0.2 | 0.2 | 0.7 |
| `FUSE-fuser-StrictCoherence-stat` | `stat_ops` | **11,349.4** | **75.1** | **134.6** | **253.4** | **690.5** |
| `FUSE-fuse3-StrictCoherence-stat` | `stat_ops` | 6,702.0 | 133.8 | 227.6 | 373.4 | 853.1 |

## Decision

1. **Freeze Linux FUSE Crate to `fuser` (`0.19+`):**
   - `fuser` outperformed `fuse3` across every measured Linux kernel FUSE metric: **`1.71x`** faster on `StrictCoherence` 4 KiB reads (`22,634.4` vs `13,242.4 OPS/s`, `4.67x` tighter `P999` tail), **`1.69x`** faster on `StrictCoherence` `stat` (`11,349.4` vs `6,702.0 OPS/s`), and **`2.42x`** faster on kernel page-cached `ExclusiveMount` (`498,261.7` vs `205,890.9 OPS/s`).
   - `fuser` provides a synchronous multi-threaded `Filesystem` trait and direct `Notifier` (`inval_inode`, `inval_entry`, `inc_epoch`), aligning with `fs-core`'s synchronous core architecture without imposing mandatory Tokio runtime coupling (`CONSTITUTION` Article 1.2 / 1.5).
2. **Freeze Linux FUSE Coherence Modes & Fast-Path Policy:**
   - Default mount mode MUST be **`Strict Coherence`** (`FOPEN_DIRECT_IO`, `entry_ttl = 0`, `attr_ttl = 0`), ensuring immediate bidirectional visibility between Core API (`HandleFastPath` / MCP / HTTP) and POSIX FUSE mounts (`INV-013`).
   - **`Balanced`** (`250 ms` TTL + kernel page cache + mandatory `Notifier::inval_inode` / `inc_epoch` invalidation on Rollback) and **`Exclusive Mount`** (`60 s` TTL, exclusive POSIX writer sessions) are frozen as explicit opt-in mount profiles.
   - Latency-sensitive AI Agent workloads SHOULD prefer Core `HandleFastPath` (`591.5K–1.97M OPS/s` and `4.69M` `batch_stat` OPS/s — `26.1x–87.1x` and `413.5x` faster than Strict FUSE respectively).
3. **Freeze Rollback Invalidation Contract:**
   - Increment `BranchEpoch` atomically on rollback and invoke `fuser::Notifier` (`inc_epoch` / `inval_inode`) for affected inodes; any subsequent FUSE I/O against pre-rollback `Handle` epochs MUST map `FsError::StaleEpoch` to `libc::ESTALE` (`INV-029`).

## Consequences

- Closes the final Stage 0 open verification item (`needs-verification` on Linux FUSE); all Stage 0 decisions across metadata, TXG, storage layout, recovery, fast path, Linux FUSE, portable images, and remote bounds are now frozen for Phase 1–2 implementation.
- Linux FUSE bindings stay strictly isolated in `fs-platform/linux` (mirroring `#[cfg(target_os = "linux")]` in `proto-io`), preserving dependency-free `fs-core` builds on Windows and macOS (`CONSTITUTION` Article 1.2).
