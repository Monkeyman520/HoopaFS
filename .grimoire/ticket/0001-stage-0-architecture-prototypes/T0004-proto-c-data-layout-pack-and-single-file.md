# Prototype C: Data Layout, Pack vs Directory, and Single-File Live Image

**Ticket ID:** T0004
**Source:** [0001-stage-0-architecture-prototypes-and-tech-freeze.md](../../spec/0001-stage-0-architecture-prototypes-and-tech-freeze.md)
**Status:** Done

## Goal

Benchmark decoupled file layout and physical allocation strategies—comparing `Log-Structured Pack / Segment` (`ST-011`) against `Local Directory Blob Store` (`ST-004`) on `100K` small files, comparing `redb` single-file inline thresholds against a Lightweight Dual-Region Single-File Container, and measuring `Extent Copy-up` vs `Full Copy-up`—to generate empirical threshold candidates for Stage 0 freeze.

## Affected Surfaces

- `prototypes/Cargo.toml` (register `proto-layout`)
- `prototypes/proto-layout/` (`layout_engine`, `pack_segment`, `dir_store`, `redb_single_file`, `dual_region_container`, `overlay_copyup`, `benches`)

## Approach

- Implement `File Layout Engine` (`Inline`, `Extent`, `Chunk`, `Extent Copy-up` vs `Full Copy-up`) decoupled from `PhysicalAllocator / ObjectIndex` (`BlobId` independent of optional BLAKE3 hash).
- Run `Pack/Segment` (`16 / 64 / 256 MiB` segments + Group Commit flush) vs `Local Directory` on `CI Fast` (`1K–10K`) and `Decision` (`100K` small files) capturing host inode consumption, open/close syscalls, `fsync` count, throughput, post-delete space reclamation, and compaction temporary-space / `P99` cost.
- Implement Lightweight Dual-Region Single-File Container (metadata page region + append-only blob region) and sweep `redb` single-file inline thresholds (`0 / 256 B / 1 KiB / 4 KiB / 16 KiB / 64 KiB`) under mixed small-file and concurrent large-write workloads.
- Sweep Chunk sizes (`64 KiB / 256 KiB / 1 MiB / 4 MiB`), `4 KiB` random overwrites, and Frozen-Lower `Extent Copy-up` vs `Full Copy-up`, comparing against host Native OS file IO at matching durability.

## Dependencies and Coordination

- **Blocked by:** `T0001` (`PhysicalAllocator` / `BlobStore` seams and benchmark harness).
- **Blocks:** `T0005` (Prototype F tests compaction and `ENOSPC` reserves on Pack layout), `T0007` (Prototype E reads/writes extents via Handle Fast Path), `T0008` (Prototype G overlays onto Overlay/Extent contract), `T0010` (Freeze Gate).
- **Coordination risks:** Pack segment format and `LocationGeneration` / `ReaderPin` hooks must align with Prototype F (`T0005`) so compaction safety tests do not duplicate storage code.

## Acceptance

- [ ] `Pack/Segment` vs `Local Directory` benchmark completes at `100K` small files (`--tier decision`) and outputs host inode count, open/fsync counts, throughput, delete reclamation, and compaction `P99` overhead.
- [ ] `redb` inline threshold sweep (`0..64 KiB`) vs Dual-Region Single-File Container benchmark completes with write amplification, throughput, and writer-stall telemetry.
- [ ] `Extent Copy-up` preserves unmodified Frozen-Lower ranges and reduces write amplification vs `Full Copy-up` on partial overwrites, with EOF-extension / sparse-gap reads returning zero bytes (`FS-012` P0 guarantee).

## Out of Scope

- Full P1 `Sparse File` hole-punching APIs, S3/OpenDAL remote adapters, or production encryption (`fs-crypto`).
