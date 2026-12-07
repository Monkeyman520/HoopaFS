# Stage 0B Prototype E: Handle Fast Path, Vectored IO & Linux FUSE (fuser vs fuse3) Benchmark (WSL2 Arch Linux)

- **Host:** `linux / x86_64` (2 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `/tmp/hoopafs-linux-target/release/proto_io_bench --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| HandleFastPath-L1Cache-read_into | read_4k_flushed | 2000 | 1970897.7 | 0.4 | 0.8 | 0.9 | 1.3 | copy_bytes_per_op=4096.00, path_resolutions=0.00 |
| HandleFastPath-RangeRead-read_into | read_4k_flushed | 2000 | 591548.1 | 1.4 | 2.0 | 9.6 | 36.1 | copy_bytes_per_op=4096.00, path_resolutions=0.00 |
| Vectored-readv-4x4KiB | read_16k_vectored | 1000 | 221619.5 | 3.9 | 5.3 | 8.5 | 45.0 | copy_bytes_per_op=16384.00, path_resolutions=0.00 |
| PathVFS-PerOpOpen | read_4k_flushed | 1000 | 510805.8 | 1.7 | 2.5 | 3.9 | 25.7 | path_resolutions=1000.00 |
| Native-Linux-FileHandle | read_4k_flushed | 2000 | 808563.7 | 1.1 | 1.7 | 3.3 | 16.2 | - |
| FUSE-fuser-StrictCoherence | read_4k_flushed | 2000 | 22634.4 | 42.2 | 74.5 | 112.7 | 179.6 | - |
| FUSE-fuser-StrictCoherence-stat | stat_ops | 2000 | 11349.4 | 75.1 | 134.6 | 253.4 | 690.5 | - |
| FUSE-fuser-Balanced | read_4k_flushed | 2000 | 494033.4 | 0.7 | 1.3 | 36.3 | 74.1 | - |
| FUSE-fuser-ExclusiveMount | read_4k_flushed | 2000 | 498261.7 | 0.7 | 1.2 | 34.2 | 84.7 | - |
| FUSE-fuse3-StrictCoherence | read_4k_flushed | 2000 | 13242.4 | 62.0 | 123.4 | 214.2 | 839.0 | - |
| FUSE-fuse3-StrictCoherence-stat | stat_ops | 2000 | 6702.0 | 133.8 | 227.6 | 373.4 | 853.1 | - |
| FUSE-fuse3-ExclusiveMount | read_4k_flushed | 2000 | 205890.9 | 0.9 | 36.7 | 81.5 | 174.9 | - |
| Core-batch_stat | stat_ops | 2000 | 4693392.4 | 0.2 | 0.2 | 0.2 | 0.7 | - |
| Native-Linux-stat | stat_ops | 2000 | 1599920.6 | 0.6 | 0.6 | 0.9 | 1.9 | - |

