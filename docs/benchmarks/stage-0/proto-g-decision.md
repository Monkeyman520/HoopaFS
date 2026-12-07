# Stage 0B Prototype G: Portable Image (work.pfs) BLAKE3 64KiB Merkle & Lazy Mount

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_image_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Durable

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| work.pfs-BLAKE3-64KiB | export_64MiB | 1 | 11.1 | 89815.3 | 89815.3 | 89815.3 | 89815.3 | image_bytes=67354279.00 |
| LazyMount-O(logN) | cold_mount_64MiB | 10 | 328.9 | 2202.1 | 10541.2 | 10541.2 | 10541.2 | bytes_read_ratio=0.00 |
| LazyMount-O(logN) | first_4k_merkle_verified_read | 10 | 328.8 | 107.9 | 211.0 | 211.0 | 211.0 | bytes_read_ratio=0.00 |
| LazyMount-O(logN) | 128_random_4k_merkle_reads | 128 | 9192.1 | 81.2 | 266.6 | 338.7 | 445.9 | block_verifications=128.00 |

