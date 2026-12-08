# Stage 6 Storage & Optimization Benchmark Report

- **OS / Arch:** windows / x86_64

## 1. Segment Compression & Incompressible Skip

| Algorithm | Dataset | Raw Bytes | Stored Bytes | Ratio | Savings % | Write MB/s | Read MB/s | Skipped |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| None | compressible_json_512k | 8388608 | 8388608 | 1.00x | 0.00% | 892.3 | 519.0 | 0 |
| None | incompressible_rand_128k | 2097152 | 2097152 | 1.00x | 0.00% | 485.5 | 3120.1 | 0 |
| LZ4 | compressible_json_512k | 8388608 | 34784 | 241.16x | 99.59% | 207.0 | 2117.1 | 0 |
| LZ4 | incompressible_rand_128k | 2097152 | 2097152 | 1.00x | 0.00% | 986.6 | 5558.6 | 16 |
| Zstd-3 | compressible_json_512k | 8388608 | 2336 | 3591.01x | 99.97% | 537.2 | 483.7 | 0 |
| Zstd-3 | incompressible_rand_128k | 2097152 | 2097152 | 1.00x | 0.00% | 69.8 | 4392.7 | 16 |

## 2. Same-Domain BLAKE3 Deduplication

- Writes: 64, Unique: 4, Logical: 1048576 B, Physical: 65536 B, Saved: 983040 B (93.75%), Throughput: 212624.6 writes/s

## 3. Remote `.pfs` Range Read Transfer Reduction

- Full `.pfs` Size: 11569 B, Mount Data Bytes Read: 0 B, Single-File (64 KiB) Download: 269 B (**97.67% transfer reduction**)

## 4. Hot/Cold Tiering Latency

- Hot Pack Hit: 4.50 us, Cold Mock S3 Miss: 334.94 us, Cold Cache Hit: 0.17 us (**1970.24x speedup vs S3 miss**)

## 5. IO-003 Registered Buffer Pool Reuse & Throughput

- Ops: 400 x 32768 B, Baseline Unpooled: 500000000.0 ops/s, Registered Pool: 1386962.6 ops/s (-99.72%), Pool Reuse Rate: 98.00%
