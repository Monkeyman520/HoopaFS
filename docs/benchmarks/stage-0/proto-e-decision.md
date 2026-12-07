# Stage 0B Prototype E: Handle Fast Path, Vectored IO & Native OS Baseline (Windows)

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_io_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| HandleFastPath-L1Cache-read_into | read_4k_flushed | 2000 | 2371916.5 | 0.4 | 0.6 | 0.8 | 0.9 | copy_bytes_per_op=4096.00, path_resolutions=0.00 |
| HandleFastPath-RangeRead-read_into | read_4k_flushed | 2000 | 266315.1 | 3.2 | 3.8 | 6.3 | 20.2 | copy_bytes_per_op=4096.00, path_resolutions=0.00 |
| Vectored-readv-4x4KiB | read_16k_vectored | 1000 | 132273.4 | 6.2 | 12.1 | 24.8 | 54.1 | copy_bytes_per_op=16384.00, path_resolutions=0.00 |
| PathVFS-PerOpOpen | read_4k_flushed | 1000 | 237276.1 | 3.8 | 5.3 | 11.1 | 28.0 | path_resolutions=1000.00 |
| Native-OS-FileHandle | read_4k_flushed | 2000 | 337342.1 | 2.7 | 3.4 | 6.8 | 21.4 | - |

