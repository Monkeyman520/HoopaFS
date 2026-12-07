# Freeze Pack/Segment Backend, Live Image Layout, and Storage Thresholds

**Status:** Proposed
**Date:** 2026-12-07

## Context

Prototype C (`proto-c-decision.md`) and Prototype F (`proto-f-faults.md`) evaluated:
1. `Pack/Segment` (`16 / 64 / 256 MiB`) vs `Local Directory` (`ST-004`) across `100,000` small files (`Pack`) and `10,000` `Writeback` / `500` `Durable` small files (`LocalDir`).
2. `LiveImage` (`work.img`) single-file `redb` inline threshold sweep (`0 B – 64 KiB`) vs `DualRegionContainer` across `1,500` mixed source + `32 KiB` build artifacts.
3. Chunk size sweep (`64 KiB – 4 MiB`) and Frozen-Lower `Extent Copy-up` vs `Full Copy-up`.

Measured results (`Seed: 20261207`):
- `Pack-64MiB`: `336,944.9 OPS/s` (`Writeback`) and `101,167.1 OPS/s` (`Durable` Group Commit, `404` fsyncs, `4` host inodes, `178.83 ms` compaction, `33.4 MB` temp space) vs `LocalDir-ST004`: `724.8 OPS/s` (`Writeback` 10K, `10,257` host inodes) and `350.7 OPS/s` (`Durable` 500, `500` fsyncs). `Pack-16MiB` took `46.88 ms` compaction (`8.35 MB` temp) at `86.2K OPS/s` Durable; `Pack-256MiB` took `620.43 ms` compaction (`108.8 MB` temp) at `89.5K OPS/s` Durable.
- `DualRegion-Container`: `14,350.3 OPS/s` (`Durable` batch-50, `space_amp = 1.59`, `11.31 MB` file) vs `redb-inline-1024B` (`11,470.5 OPS/s`, `space_amp = 2.44`, `17.38 MB`) vs `redb-inline-4096B/16384B` (`7,384 / 7,863 OPS/s`, `space_amp = 4.81`, `34.22 MB`) vs `redb-inline-65536B` (`5,056.0 OPS/s`, `space_amp = 9.55`, `67.91 MB`).
- `Chunk-1024KiB`: `59,435.4 OPS/s` (P99 `29.5 us`, `write_amp = 1.00`) vs `Chunk-256KiB` (`30,222.9 OPS/s`, P99 `85.6 us`).
- `ExtentCopyUp` vs `FullCopyUp`: `32,768 B` written (`1.00x`, `19,612.7 OPS/s`) vs `16,805,888 B` written (`512.88x`, `160.2 OPS/s`).

## Decision

1. **P0 Primary Local Data Backend:** Freeze **`Log-Structured Pack / Segment` (`ST-011`)** with default segment size **`64 MiB`** (configurable `16–256 MiB`). Demote `LocalDir-ST004` strictly to debug/reference tooling.
2. **Single-File `LiveImage` (`work.img`) Layout:** Freeze **`DualRegionContainer`** (Region A CRC32C-verified metadata index + Region B sequential append-only blob region) as the primary high-throughput Live Image layout; retain **`redb` single-file mode** ONLY with a strict **`1 KiB` default inline threshold** (`16 KiB` hard ceiling; `64 KiB` inline forbidden) for minimal embedded deployments.
3. **Frozen Layout & Overlay Constants:**
   - `INLINE_THRESHOLD = 1 KiB` (`1024 B` default, `16 KiB` max ceiling)
   - `PACK_SEGMENT_SIZE = 64 MiB` (`16–256 MiB` tunable)
   - `DEFAULT_CHUNK_SIZE = 1 MiB` (`256 KiB–1 MiB` range)
   - `OVERLAY_COPY_UP_DEFAULT = ExtentCopyUp` (with `FullCopyUp` fallback only when unsafe to share).

## Consequences

- Eliminates host-inode exhaustion and small-file `fsync` bottlenecks (`~288x` Durable throughput gain over `LocalDir`), bounds Pack compaction temp space to ~`33 MiB` per segment, and cuts Frozen-Lower patch write amplification by `512x`.
- Requires Phase 1 to implement `DualRegionContainer` crash-safe double-buffered Region A superblock headers alongside `PackSegmentStore` compaction.
