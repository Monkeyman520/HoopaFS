# HoopaFS Stage 6 Verification & Benchmark Report

- **Phase:** Phase 5 · 演进过渡 — Stage 6（远程对象存储与高级存储优化 / 分布式演进 Stage B: Standalone + Remote Blob + Cache）
- **Specifications & ADR:**
  - [Spec 0007](file:///d:/HoopaFS/.grimoire/spec/0007-stage-6-remote-storage-and-advanced-optimization.md)
  - [ADR-0017](file:///d:/HoopaFS/.grimoire/adr/0017-stage-6-remote-storage-and-advanced-optimization.md)
- **Raw Benchmark Artifacts:**
  - [stage6-bench.json](file:///d:/HoopaFS/docs/benchmarks/stage-6/stage6-bench.json) / [stage6-bench.md](file:///d:/HoopaFS/docs/benchmarks/stage-6/stage6-bench.md)
  - [st013-eval.json](file:///d:/HoopaFS/docs/benchmarks/stage-6/st013-eval.json) / [st013-eval.md](file:///d:/HoopaFS/docs/benchmarks/stage-6/st013-eval.md)

---

## 1. Environment & Platform Notes

- **Primary Benchmark Host:** `windows / x86_64` (`--release` profile, generated `stage6-bench.json` + `st013-eval.json`).
- **Linux Kernel Verification Host:** WSL2 `archlinux` (`6.18.58.1-microsoft-standard-WSL2`), native `fuser 0.19.0` `FUSE_PASSTHROUGH` test coverage in `fs-platform`.
- **S3 Target:** Offline benchmarks and HTTP/OpenDAL S3 tests run against the deterministic in-process loopback `MockS3Server` (`127.0.0.1` ephemeral port). No external live S3/MinIO server is assumed unless `HOOPA_LIVE_S3_ENDPOINT` is provided; mock loopback numbers measure protocol, serialization, retry/timeout, and caching overhead rather than WAN object-store tail latency.

---

## 2. Unified `BackendCapabilities` Conformance (`INV-025`)

Verified in `stage6_unified_backend_capabilities_conformance_matrix` ([tests/stage6_exit_gate/main.rs](file:///d:/HoopaFS/tests/stage6_exit_gate/main.rs#L140-L435)) across 12 storage / lower backends:

1. `Memory` (`MemoryBlobStore`) — `!durable_persistence && !supports_remote_blob`
2. `Pack` (`PackSegmentStore`) — `durable_persistence && supports_compaction && !supports_remote_blob`
3. `LocalDir` (`LocalDirBlobStore`) — `durable_persistence && supports_range_read`
4. `DualRegionImage` (`DualRegionContainer`) — `durable_persistence && supports_range_read`
5. `RedbSingleFile` (`RedbSingleFileStore`) — `durable_persistence && supports_range_read`
6. `OpenDalBlobStore(S3)` (+ read-only `OpenDalServiceConfig::Http` write rejection) — `durable_persistence && supports_remote_blob && supports_range_read`; HTTP write fails closed with `FsError::CapabilityUnsupported`
7. `TieredBlobStore` — `supports_tiering && supports_remote_blob`
8. `NfsV3Client` (`NfsV3BlobStore` loopback) — `supports_remote_blob && !shared_transaction_domain`
9. `ExternalMountBackend` (`probe_external_mount`) — `supports_remote_blob && !shared_transaction_domain`; fails closed with `FsError::CapabilityUnsupported` when `require_network_share = true` on a non-network local path
10. `PortableImageLower` (local `.pfs` & remote Range Read `OpenDalRangeSource` / `HttpRangeSource`) — `durable_persistence && supports_range_read && supports_compression && supports_remote_blob` (`data_bytes_read = 0` at mount time)
11. `ZipFrozenLower` — read-only `FrozenLower` archive (`supports_range_read && supports_compression && !supports_snapshots && !supports_ephemeral_checkpoints`)
12. `TarFrozenLower` — read-only `.tar` / `.tar.gz` `FrozenLower` archive

All profile contract violations (such as `FilesystemProfile::RemoteWorkspace` or `FilesystemProfile::DurableStorage` on volatile/unsupported capability sets, and encrypted cross-domain dedup without explicit opt-in) fail closed with `FsError::CapabilityUnsupported`.

`fs-core` boundary verification: [crates/fs-core/Cargo.toml](file:///d:/HoopaFS/crates/fs-core/Cargo.toml) contains zero Stage 6 third-party runtime/codec/FUSE crates (`opendal`, `tokio`, `lz4_flex`, `zstd`, `zip`, `tar`, `flate2`, `fuser`, `io-uring`), enforced by `fs_core_has_zero_forbidden_dependencies`.

---

## 3. Quantified Stage 6 Storage & Optimization Results (`--release`)

### 3.1 Independent Data Segment Compression (`ST-007` / `Codec`)

| Algorithm | Dataset | Raw Bytes | Stored Bytes | Ratio | Space Savings | Write MB/s | Read MB/s | Skipped Blocks |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `None` | `compressible_json_512k` | 8,388,608 | 8,388,608 | 1.00x | 0.00% | 892.3 | 519.0 | 0 |
| `None` | `incompressible_rand_128k` | 2,097,152 | 2,097,152 | 1.00x | 0.00% | 485.5 | 3,120.1 | 0 |
| `LZ4` | `compressible_json_512k` | 8,388,608 | 34,784 | **241.16x** | **99.59%** | 207.0 | **2,117.1** | 0 |
| `LZ4` | `incompressible_rand_128k` | 2,097,152 | 2,097,152 | 1.00x | 0.00% | 986.6 | 5,558.6 | **16** |
| `Zstd-3` | `compressible_json_512k` | 8,388,608 | 2,336 | **3,591.01x** | **99.97%** | 537.2 | 483.7 | 0 |
| `Zstd-3` | `incompressible_rand_128k` | 2,097,152 | 2,097,152 | 1.00x | 0.00% | 69.8 | 4,392.7 | **16** |

- Compressible JSON achieves **99.59%** space savings under `LZ4` (**2,117.1 MB/s** read throughput) and **99.97%** savings under `Zstd-3`.
- High-entropy random payloads trigger incompressible bypass automatically (**16/16 blocks skipped**, zero expansion).

### 3.2 Same-Security-Domain BLAKE3 Deduplication

- **Workload:** 64 writes across 4 unique contents (`1,048,576 B` logical).
- **Physical Stored:** `65,536 B` (**983,040 B saved**, **93.75%** space reduction).
- **Throughput:** `212,624.6 writes/s`.
- **Cross-Domain Isolation:** Verified distinct physical locations across different `SecurityDomainId` values (`SecurityDomainId(1)` vs `SecurityDomainId(2)`), preventing cross-tenant deduplication oracle leaks unless explicitly opted in.

### 3.3 Remote `.pfs` On-Demand Range Read + Merkle Verification (`IMG-014`, `IMG-017`)

- **Payload vs Archive:** `786,432 B` raw unique input exported into `11,569 B` compressed `.pfs`.
- **Lazy Mount Transfer:** **`0 B`** of file payload read on mount.
- **Single-File Read (`64 KiB` target file):** **`269 B`** downloaded over `HttpRangeSource` / `OpenDalRangeSource` — **`97.67%` network transfer reduction** vs full image download, with chunked BLAKE3 Merkle verification on every read range and tamper rejection.

### 3.4 Hot/Cold Tiering (`PackSegmentStore` + `MockS3Server` + Local Cache)

- **Hot Pack Hit:** `4.50 us` average latency.
- **Cold Object-Store Miss:** `334.94 us` average latency.
- **Cold Cache Hit:** `0.17 us` average latency — **`1,970.24x` speedup vs S3 miss**.

### 3.5 `IO-003` Registered Buffer Pool & Bounded Submission Ring (`fs-core` + `fs-platform`)

- **Workload:** `400` operations x `32,768 B` payload (`13.1 MB` total recycled).
- **Registered Buffer Pool Reuse:** **`98.00%`** reuse rate across the fixed `RegisteredBufferPool` (`1,386,962.6 ops/s` through `IoSubmissionRing`).
- **Benchmark Note:** The tight CPU-only unpooled baseline loop (`vec!` buffer allocation without real kernel DMA/page pinning) reports `500,000,000.0 ops/s` (`-99.72%` vs baseline) in user-space memory; the real benefit of `IO-003` is **98.00% bounded buffer reuse** and backpressure control when paired with `io_uring` fixed buffers on Linux (`IoUringProbe` / `probe_io_uring()`).

### 3.6 Linux `FUSE_PASSTHROUGH` & `io_uring` Probe Semantics

- `fs-platform` implements Linux `FUSE_PASSTHROUGH` read-only backing file descriptor registration (`passthrough_backing_open_fd` + `coherence` / `FusePassthroughMode`) via native `fuser 0.19.0`, compiled and verified on WSL2 `archlinux` (`6.18.58.1-microsoft-standard-WSL2`).
- `probe_fuse_passthrough()` and `probe_io_uring()` probe host kernel capabilities honestly without spoofing (`CAP_SYS_ADMIN` / `kernel_version` / ring probe), failing closed with `CapabilityUnsupported` when `ForceKernel` is requested on unsupported hosts.

---

## 4. `ST-013` Custom Metadata Engine Evaluation (Fair Durability Comparison)

Evaluated in [prototypes/proto-meta-eval](file:///d:/HoopaFS/prototypes/proto-meta-eval/src/lib.rs) across `N = 3` iterations (`Writeback` at 500 files, `Durable` at 50 files) comparing `RouteD-MemBTree-WAL`, `RouteC-redb`, and experimental `ST013-PagedSST-WAL`:

| Engine | Durability | Files | Create OPS/s | Lookup OPS/s | Lookup P50 (us) | Lookup P99 (us) | Readdir OPS/s | Cold Reopen (ms) | Est. Mem (B) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `RouteD-MemBTree-WAL` | `Writeback` | 500 | 3,764.1 | 1,641,765.8 | 0.50 | 1.50 | 4,621,965.3 | 39.12 | 180,264 |
| `RouteC-redb` | `Writeback` | 500 | 133.1 | 75,630.7 | 6.97 | 121.90 | 281,544.3 | 31.50 | 64,384 |
| `ST013-PagedSST-WAL` | `Writeback` | 500 | 2,898.6 | 1,418,895.4 | 0.53 | 1.53 | 6,254,909.4 | 43.33 | 180,264 |
| `RouteD-MemBTree-WAL` | `Durable` | 50 | 78.6 | 1,312,914.9 | 0.47 | 7.77 | 3,052,173.6 | 46.71 | 18,264 |
| `RouteC-redb` | `Durable` | 50 | 56.3 | 112,738.3 | 6.60 | 116.57 | 539,200.3 | 41.57 | 6,784 |
| `ST013-PagedSST-WAL` | `Durable` | 50 | 181.9 | 696,714.5 | 0.67 | 28.23 | 1,555,849.4 | 48.39 | 18,264 |

- **Decision:** **`DEFER` (Retain `RouteD` + `RouteC` for Stage 6)**.
- **Rationale:** Under identical `Writeback` semantics, `RouteD-MemBTree-WAL` outperforms or matches experimental `ST013-PagedSST-WAL` on create throughput (`3,764.1` vs `2,898.6` OPS/s), lookup latency (`1.50` vs `1.53` us P99), and cold reopen (`39.12` vs `43.33` ms), while `RouteC-redb` provides low-memory persistent storage (`64,384 B` at 500 files). Experimental `ST-013` remains isolated in `prototypes/proto-meta-eval` and is deferred until Phase 6 workloads exceed `RouteD` memory bounds.
