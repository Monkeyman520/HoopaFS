# Stage 0A Prototype C: Data Layout, Pack vs Directory & Single-File Live Image

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_layout_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Pack-16MiB | small_files_100000_write_compact | 100000 | 307732.7 | 583.0 | 2044.8 | 4221.4 | 11011.1 | compact_ms=47.78, compact_temp_bytes=8352013.00, fsync_calls=0.00, host_inodes=14.00, open_syscalls=15.00, post_compact_disk_bytes=210086630.00, pre_compact_disk_bytes=218450160.00 |
| Pack-64MiB | small_files_100000_write_compact | 100000 | 336944.9 | 544.5 | 2051.1 | 3043.9 | 5959.7 | compact_ms=196.70, compact_temp_bytes=33408208.00, fsync_calls=0.00, host_inodes=4.00, open_syscalls=5.00, post_compact_disk_bytes=184995884.00, pre_compact_disk_bytes=218450160.00 |
| Pack-256MiB | small_files_100000_write_compact | 100000 | 314774.9 | 579.0 | 2127.3 | 3351.7 | 5230.4 | compact_ms=622.29, compact_temp_bytes=108750080.00, fsync_calls=0.00, host_inodes=2.00, open_syscalls=3.00, post_compact_disk_bytes=109550080.00, pre_compact_disk_bytes=218450160.00 |
| LocalDir-ST004 | small_files_10000_write | 10000 | 724.8 | 930.7 | 3901.4 | 7157.9 | 15620.4 | fsync_calls=0.00, host_inodes=10257.00, open_syscalls=10000.00 |
| Native-OS-FS | small_files_10000_write | 10000 | 811.2 | 929.3 | 2924.1 | 5625.9 | 12789.2 | - |
| redb-inline-0B | live_image_mixed_1500 | 1500 | 1714.8 | 160.5 | 517.5 | 2248.7 | 38893.1 | file_size_bytes=135278592.00, space_amp=19.02 |
| redb-inline-256B | live_image_mixed_1500 | 1500 | 4114.8 | 134.7 | 425.3 | 1224.1 | 16312.9 | file_size_bytes=135278592.00, space_amp=19.02 |
| redb-inline-1024B | live_image_mixed_1500 | 1500 | 4462.7 | 135.4 | 434.4 | 1123.8 | 14350.7 | file_size_bytes=135278592.00, space_amp=19.02 |
| redb-inline-4096B | live_image_mixed_1500 | 1500 | 4567.4 | 145.9 | 410.4 | 920.0 | 8180.1 | file_size_bytes=67907584.00, space_amp=9.55 |
| redb-inline-16384B | live_image_mixed_1500 | 1500 | 4646.2 | 147.9 | 415.4 | 899.5 | 8114.0 | file_size_bytes=67907584.00, space_amp=9.55 |
| redb-inline-65536B | live_image_mixed_1500 | 1500 | 3440.3 | 145.1 | 765.0 | 1927.1 | 15791.7 | file_size_bytes=135278592.00, space_amp=19.02 |
| DualRegion-Container | live_image_mixed_1500 | 1500 | 6548.3 | 143.5 | 303.8 | 485.6 | 1240.1 | file_size_bytes=11308524.00, space_amp=1.59 |
| Chunk-64KiB | random_4k_overwrite | 64 | 24109.1 | 39.0 | 51.3 | 78.4 | 138.0 | extent_count=383.00, write_amp=1.00 |
| Chunk-256KiB | random_4k_overwrite | 64 | 30222.9 | 24.9 | 69.8 | 85.6 | 153.9 | extent_count=191.00, write_amp=1.00 |
| Chunk-1024KiB | random_4k_overwrite | 64 | 59435.4 | 15.7 | 24.8 | 29.5 | 56.8 | extent_count=143.00, write_amp=1.00 |
| Chunk-4096KiB | random_4k_overwrite | 64 | 55661.9 | 14.2 | 44.9 | 53.6 | 124.0 | extent_count=131.00, write_amp=1.00 |
| ExtentCopyUp | frozen_lower_partial_overwrite | 8 | 19612.7 | 44.3 | 160.8 | 160.8 | 160.8 | bytes_written=32768.00, write_amp_vs_logical_patch=1.00 |
| FullCopyUp | frozen_lower_partial_overwrite | 8 | 160.2 | 34.0 | 49375.1 | 49375.1 | 49375.1 | bytes_written=16805888.00, write_amp_vs_logical_patch=512.88 |

## Durability: Durable

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Pack-16MiB | small_files_100000_write_compact | 100000 | 86191.0 | 2176.3 | 5345.0 | 8039.1 | 32794.1 | compact_ms=46.88, compact_temp_bytes=8352013.00, fsync_calls=414.00, host_inodes=14.00, open_syscalls=15.00, post_compact_disk_bytes=210086630.00, pre_compact_disk_bytes=218450160.00 |
| Pack-64MiB | small_files_100000_write_compact | 100000 | 101167.1 | 1924.4 | 5004.3 | 6990.9 | 9818.6 | compact_ms=178.83, compact_temp_bytes=33408208.00, fsync_calls=404.00, host_inodes=4.00, open_syscalls=5.00, post_compact_disk_bytes=184995884.00, pre_compact_disk_bytes=218450160.00 |
| Pack-256MiB | small_files_100000_write_compact | 100000 | 89457.2 | 2261.2 | 5252.4 | 7232.6 | 11524.5 | compact_ms=620.43, compact_temp_bytes=108750080.00, fsync_calls=401.00, host_inodes=2.00, open_syscalls=3.00, post_compact_disk_bytes=109550080.00, pre_compact_disk_bytes=218450160.00 |
| LocalDir-ST004 | small_files_500_per_file_fsync | 500 | 350.7 | 2347.1 | 5417.9 | 6805.8 | 8421.2 | fsync_calls=500.00, host_inodes=757.00 |
| redb-inline-0B | live_image_batch50_1500 | 1500 | 7699.0 | 5453.2 | 17437.2 | 20986.9 | 20986.9 | file_size_bytes=17379328.00, space_amp=2.44 |
| redb-inline-256B | live_image_batch50_1500 | 1500 | 12412.4 | 3152.3 | 9717.8 | 11261.5 | 11261.5 | file_size_bytes=17379328.00, space_amp=2.44 |
| redb-inline-1024B | live_image_batch50_1500 | 1500 | 11470.5 | 3587.1 | 8220.9 | 13901.3 | 13901.3 | file_size_bytes=17379328.00, space_amp=2.44 |
| redb-inline-4096B | live_image_batch50_1500 | 1500 | 7384.1 | 6372.5 | 14301.1 | 15143.2 | 15143.2 | file_size_bytes=34222080.00, space_amp=4.81 |
| redb-inline-16384B | live_image_batch50_1500 | 1500 | 7863.4 | 4938.7 | 12742.7 | 14332.6 | 14332.6 | file_size_bytes=34222080.00, space_amp=4.81 |
| redb-inline-65536B | live_image_batch50_1500 | 1500 | 5056.0 | 8386.7 | 18538.9 | 29991.1 | 29991.1 | file_size_bytes=67907584.00, space_amp=9.55 |
| redb-inline-1024B | live_image_single_tx_100 | 100 | 546.3 | 1504.6 | 3695.3 | 4553.1 | 4922.1 | - |
| redb-inline-16384B | live_image_single_tx_100 | 100 | 537.1 | 1494.5 | 3523.5 | 4707.3 | 4841.0 | - |
| DualRegion-Container | live_image_batch50_1500 | 1500 | 14350.3 | 2881.5 | 5535.9 | 8042.1 | 8042.1 | file_size_bytes=11308524.00, space_amp=1.59 |
| DualRegion-Container | live_image_single_tx_100 | 100 | 378.3 | 2196.3 | 4195.4 | 9144.1 | 9147.3 | - |

