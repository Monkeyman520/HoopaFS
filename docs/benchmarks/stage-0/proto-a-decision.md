# Stage 0A Prototype A: 4-Way Metadata Engine Comparison

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_meta_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Volatile

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-Mem | populate_files | 10000 | 382740.0 | 26127.4 | 26127.4 | 26127.4 | 26127.4 | bytes_written=2140855.00, mem_bytes_per_inode=341.88 |
| A:MVCC-Mem | point_lookup_depth1 | 20000 | 415877.4 | 1.6 | 4.0 | 7.9 | 15.0 | - |
| A:MVCC-Mem | readdir_200 | 200 | 68.3 | 13838.1 | 21724.5 | 24569.4 | 26772.7 | - |
| A:MVCC-Mem | single_create_tx | 2000 | 166924.0 | 4.9 | 6.8 | 8.3 | 81.0 | bytes_per_create_tx=276.49 |
| A:MVCC-Mem | point_lookup_depth1 | 2000 | 284131.3 | 2.7 | 6.3 | 8.4 | 11.0 | read_amp_vs_depth1=1.00 |
| A:MVCC-Mem | point_lookup_depth4 | 2000 | 143500.8 | 5.4 | 11.2 | 16.5 | 80.8 | read_amp_vs_depth1=1.98 |
| A:MVCC-Mem | point_lookup_depth16 | 2000 | 30215.0 | 31.1 | 40.7 | 64.1 | 345.2 | read_amp_vs_depth1=9.40 |
| A:MVCC-Mem | point_lookup_depth64 | 2000 | 9704.7 | 77.3 | 154.5 | 276.6 | 880.4 | read_amp_vs_depth1=29.28 |
| A:MVCC-Mem | snapshot_create | 63 | 213.5 | 1.3 | 5.2 | 10.0 | 16.8 | - |
| C:MutableHead-Mem | populate_files | 10000 | 175297.7 | 57045.8 | 57045.8 | 57045.8 | 57045.8 | bytes_written=2468798.00, mem_bytes_per_inode=374.48 |
| C:MutableHead-Mem | point_lookup_depth1 | 20000 | 798189.7 | 0.9 | 1.4 | 2.2 | 4.5 | - |
| C:MutableHead-Mem | readdir_200 | 200 | 119.9 | 7894.4 | 11664.7 | 14335.2 | 15650.5 | - |
| C:MutableHead-Mem | single_create_tx | 2000 | 190325.7 | 4.4 | 5.7 | 7.2 | 114.2 | bytes_per_create_tx=359.48 |
| C:MutableHead-Mem | point_lookup_depth1 | 2000 | 816593.2 | 0.9 | 1.4 | 1.8 | 3.7 | read_amp_vs_depth1=1.00 |
| C:MutableHead-Mem | point_lookup_depth4 | 2000 | 170897.8 | 5.2 | 8.5 | 9.5 | 16.6 | read_amp_vs_depth1=4.78 |
| C:MutableHead-Mem | point_lookup_depth16 | 2000 | 41346.9 | 21.7 | 37.0 | 50.9 | 92.6 | read_amp_vs_depth1=19.75 |
| C:MutableHead-Mem | point_lookup_depth64 | 2000 | 10708.4 | 85.9 | 139.5 | 174.0 | 306.4 | read_amp_vs_depth1=76.26 |
| C:MutableHead-Mem | snapshot_create | 63 | 252.0 | 2.6 | 3.4 | 5.3 | 7.2 | - |
| B:CoWTree-Mem | populate_files | 10000 | 26465.3 | 377853.0 | 377853.0 | 377853.0 | 377853.0 | bytes_written=59673948.00, mem_bytes_per_inode=6365.79 |
| B:CoWTree-Mem | point_lookup_depth1 | 20000 | 69522.1 | 11.8 | 22.7 | 33.4 | 92.3 | - |
| B:CoWTree-Mem | readdir_200 | 200 | 169.4 | 5459.3 | 8410.0 | 9787.2 | 13150.9 | - |
| B:CoWTree-Mem | single_create_tx | 2000 | 12454.5 | 67.4 | 141.8 | 239.2 | 487.0 | bytes_per_create_tx=6701.25 |
| B:CoWTree-Mem | point_lookup_depth1 | 2000 | 78476.3 | 11.8 | 18.8 | 22.8 | 47.5 | read_amp_vs_depth1=1.00 |
| B:CoWTree-Mem | point_lookup_depth4 | 2000 | 61837.0 | 12.8 | 23.7 | 32.2 | 133.4 | read_amp_vs_depth1=1.27 |
| B:CoWTree-Mem | point_lookup_depth16 | 2000 | 80150.7 | 11.8 | 15.1 | 19.8 | 36.6 | read_amp_vs_depth1=0.98 |
| B:CoWTree-Mem | point_lookup_depth64 | 2000 | 77021.4 | 11.8 | 19.4 | 23.4 | 38.1 | read_amp_vs_depth1=1.02 |
| B:CoWTree-Mem | snapshot_create | 63 | 569.1 | 1.3 | 2.3 | 4.5 | 14.4 | - |
| D:ArcTree-Volatile | populate_files | 10000 | 104485.7 | 95706.9 | 95706.9 | 95706.9 | 95706.9 | bytes_written=0.00, mem_bytes_per_inode=264.04 |
| D:ArcTree-Volatile | point_lookup_depth1 | 20000 | 1423224.2 | 0.4 | 0.8 | 1.5 | 4.0 | - |
| D:ArcTree-Volatile | readdir_200 | 200 | 294.4 | 3086.3 | 5019.7 | 8868.1 | 10381.8 | - |
| D:ArcTree-Volatile | single_create_tx | 2000 | 82376.7 | 10.8 | 16.9 | 24.1 | 56.4 | bytes_per_create_tx=0.00 |
| D:ArcTree-Volatile | point_lookup_depth1 | 2000 | 1433897.3 | 0.4 | 0.9 | 1.5 | 2.1 | read_amp_vs_depth1=1.00 |
| D:ArcTree-Volatile | point_lookup_depth4 | 2000 | 1769911.5 | 0.3 | 0.5 | 0.7 | 1.0 | read_amp_vs_depth1=0.81 |
| D:ArcTree-Volatile | point_lookup_depth16 | 2000 | 1799208.3 | 0.3 | 0.5 | 0.7 | 1.5 | read_amp_vs_depth1=0.80 |
| D:ArcTree-Volatile | point_lookup_depth64 | 2000 | 1743679.2 | 0.3 | 0.5 | 0.7 | 1.0 | read_amp_vs_depth1=0.82 |
| D:ArcTree-Volatile | snapshot_create | 63 | 12044.0 | 0.1 | 0.6 | 1.3 | 1.8 | - |

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-SQLite-NORMAL | populate_files | 10000 | 139903.0 | 71478.1 | 71478.1 | 71478.1 | 71478.1 | bytes_written=6807080.00, mem_bytes_per_inode=0.00 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth1 | 20000 | 58177.0 | 14.8 | 30.0 | 59.6 | 158.4 | - |
| A:MVCC-SQLite-NORMAL | readdir_200 | 200 | 50.6 | 19257.8 | 26586.1 | 33880.9 | 43984.6 | - |
| A:MVCC-SQLite-NORMAL | single_create_tx | 2000 | 6178.0 | 100.7 | 198.3 | 1164.5 | 8392.5 | bytes_per_create_tx=757.84 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth1 | 2000 | 63785.7 | 14.4 | 26.9 | 38.3 | 86.3 | read_amp_vs_depth1=1.00 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth4 | 2000 | 22680.4 | 39.4 | 61.5 | 108.1 | 280.0 | read_amp_vs_depth1=2.81 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth16 | 2000 | 5770.4 | 152.3 | 254.5 | 350.5 | 527.3 | read_amp_vs_depth1=11.05 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth64 | 2000 | 1202.0 | 661.6 | 1570.6 | 2486.0 | 4765.5 | read_amp_vs_depth1=53.06 |
| A:MVCC-SQLite-NORMAL | snapshot_create | 63 | 29.2 | 43.9 | 99.7 | 114.8 | 148.0 | - |
| D:ArcTree+WAL-Writeback | populate_files | 10000 | 60362.0 | 165667.1 | 165667.1 | 165667.1 | 165667.1 | bytes_written=2350712.00, mem_bytes_per_inode=264.04 |
| D:ArcTree+WAL-Writeback | point_lookup_depth1 | 20000 | 1115075.8 | 0.4 | 1.6 | 4.9 | 8.7 | - |
| D:ArcTree+WAL-Writeback | readdir_200 | 200 | 281.1 | 3157.8 | 5764.3 | 7446.9 | 8358.4 | - |
| D:ArcTree+WAL-Writeback | single_create_tx | 2000 | 43020.7 | 11.9 | 19.8 | 51.9 | 160.0 | bytes_per_create_tx=1376.67 |
| D:ArcTree+WAL-Writeback | point_lookup_depth1 | 2000 | 787525.6 | 0.7 | 2.6 | 5.5 | 9.2 | read_amp_vs_depth1=1.00 |
| D:ArcTree+WAL-Writeback | point_lookup_depth4 | 2000 | 1405086.4 | 0.4 | 0.8 | 1.1 | 1.5 | read_amp_vs_depth1=0.56 |
| D:ArcTree+WAL-Writeback | point_lookup_depth16 | 2000 | 1490757.3 | 0.4 | 0.7 | 0.9 | 1.2 | read_amp_vs_depth1=0.53 |
| D:ArcTree+WAL-Writeback | point_lookup_depth64 | 2000 | 1665833.7 | 0.4 | 0.6 | 0.8 | 1.1 | read_amp_vs_depth1=0.47 |
| D:ArcTree+WAL-Writeback | snapshot_create | 63 | 8716.3 | 0.3 | 1.2 | 3.0 | 4.3 | - |
| D:ArcTree+WAL-Writeback | wal_recovery_reopen | 1 | 8.5 | 117543.8 | 117543.8 | 117543.8 | 117543.8 | - |

## Durability: Durable

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-redb | populate_files | 10000 | 70431.8 | 141981.4 | 141981.4 | 141981.4 | 141981.4 | bytes_written=8957952.00, mem_bytes_per_inode=0.00 |
| A:MVCC-redb | point_lookup_depth1 | 20000 | 182000.8 | 4.4 | 7.5 | 9.5 | 27.2 | - |
| A:MVCC-redb | readdir_200 | 200 | 88.4 | 10596.2 | 16204.8 | 21039.2 | 28657.0 | - |
| A:MVCC-redb | single_create_tx | 2000 | 637.5 | 1359.4 | 2490.1 | 4375.6 | 5455.2 | bytes_per_create_tx=0.00 |
| A:MVCC-redb | point_lookup_depth1 | 2000 | 247133.3 | 3.2 | 6.0 | 8.2 | 21.3 | read_amp_vs_depth1=1.00 |
| A:MVCC-redb | point_lookup_depth4 | 2000 | 73625.8 | 12.4 | 19.9 | 30.3 | 55.0 | read_amp_vs_depth1=3.36 |
| A:MVCC-redb | point_lookup_depth16 | 2000 | 18243.8 | 47.3 | 79.0 | 103.7 | 221.4 | read_amp_vs_depth1=13.55 |
| A:MVCC-redb | point_lookup_depth64 | 2000 | 4255.3 | 205.6 | 360.8 | 511.7 | 740.5 | read_amp_vs_depth1=58.08 |
| A:MVCC-redb | snapshot_create | 63 | 70.0 | 1332.3 | 1943.2 | 2000.1 | 4492.1 | - |
| A:MVCC-SQLite-FULL | populate_files | 10000 | 86214.3 | 115990.1 | 115990.1 | 115990.1 | 115990.1 | bytes_written=6807080.00, mem_bytes_per_inode=0.00 |
| A:MVCC-SQLite-FULL | point_lookup_depth1 | 20000 | 68723.3 | 12.1 | 28.1 | 48.6 | 127.4 | - |
| A:MVCC-SQLite-FULL | readdir_200 | 200 | 61.2 | 15826.3 | 21390.8 | 23798.8 | 28498.2 | - |
| A:MVCC-SQLite-FULL | single_create_tx | 2000 | 672.9 | 1318.9 | 2254.1 | 4520.2 | 12227.9 | bytes_per_create_tx=757.84 |
| A:MVCC-SQLite-FULL | point_lookup_depth1 | 2000 | 84421.3 | 10.7 | 19.6 | 30.7 | 55.2 | read_amp_vs_depth1=1.00 |
| A:MVCC-SQLite-FULL | point_lookup_depth4 | 2000 | 28476.5 | 32.0 | 52.3 | 75.6 | 197.8 | read_amp_vs_depth1=2.96 |
| A:MVCC-SQLite-FULL | point_lookup_depth16 | 2000 | 7301.3 | 125.5 | 206.6 | 283.6 | 425.5 | read_amp_vs_depth1=11.56 |
| A:MVCC-SQLite-FULL | point_lookup_depth64 | 2000 | 1643.9 | 544.3 | 914.8 | 1306.9 | 1790.5 | read_amp_vs_depth1=51.35 |
| A:MVCC-SQLite-FULL | snapshot_create | 63 | 34.1 | 1242.9 | 1743.7 | 1947.2 | 4424.6 | - |
| B:CoWTree-redb | populate_files | 10000 | 10862.7 | 920582.4 | 920582.4 | 920582.4 | 920582.4 | bytes_written=135278592.00, mem_bytes_per_inode=0.00 |
| B:CoWTree-redb | point_lookup_depth1 | 20000 | 56861.4 | 15.3 | 28.1 | 39.9 | 88.3 | - |
| B:CoWTree-redb | readdir_200 | 200 | 153.9 | 5852.3 | 9590.1 | 11992.3 | 14209.9 | - |
| B:CoWTree-redb | single_create_tx | 2000 | 574.0 | 1523.3 | 2988.1 | 4716.7 | 5868.8 | bytes_per_create_tx=0.00 |
| B:CoWTree-redb | point_lookup_depth1 | 2000 | 54319.8 | 15.9 | 31.0 | 45.5 | 59.9 | read_amp_vs_depth1=1.00 |
| B:CoWTree-redb | point_lookup_depth4 | 2000 | 62787.4 | 13.9 | 25.0 | 37.9 | 92.4 | read_amp_vs_depth1=0.87 |
| B:CoWTree-redb | point_lookup_depth16 | 2000 | 60237.5 | 14.6 | 25.4 | 34.8 | 51.0 | read_amp_vs_depth1=0.90 |
| B:CoWTree-redb | point_lookup_depth64 | 2000 | 51005.1 | 16.4 | 29.6 | 42.4 | 112.7 | read_amp_vs_depth1=1.06 |
| B:CoWTree-redb | snapshot_create | 63 | 140.5 | 1418.0 | 2093.7 | 3163.7 | 4333.8 | - |
| C:MutableHead-redb | populate_files | 10000 | 76901.4 | 130036.7 | 130036.7 | 130036.7 | 130036.7 | bytes_written=8957952.00, mem_bytes_per_inode=0.00 |
| C:MutableHead-redb | point_lookup_depth1 | 20000 | 452990.9 | 1.6 | 2.9 | 6.1 | 17.4 | - |
| C:MutableHead-redb | readdir_200 | 200 | 159.7 | 5681.5 | 8811.3 | 10825.7 | 40144.7 | - |
| C:MutableHead-redb | single_create_tx | 2000 | 648.8 | 1331.8 | 2459.0 | 4585.8 | 5759.2 | bytes_per_create_tx=0.00 |
| C:MutableHead-redb | point_lookup_depth1 | 2000 | 425577.2 | 1.6 | 3.5 | 6.8 | 18.3 | read_amp_vs_depth1=1.00 |
| C:MutableHead-redb | point_lookup_depth4 | 2000 | 61204.9 | 14.1 | 24.9 | 38.0 | 62.9 | read_amp_vs_depth1=6.95 |
| C:MutableHead-redb | point_lookup_depth16 | 2000 | 13465.3 | 62.9 | 121.1 | 160.5 | 319.8 | read_amp_vs_depth1=31.61 |
| C:MutableHead-redb | point_lookup_depth64 | 2000 | 3157.8 | 265.3 | 502.0 | 691.9 | 1053.5 | read_amp_vs_depth1=134.77 |
| C:MutableHead-redb | snapshot_create | 63 | 56.0 | 1504.9 | 3081.8 | 4628.0 | 4628.1 | - |
| D:ArcTree+WAL-Durable | populate_files | 10000 | 66439.5 | 150512.8 | 150512.8 | 150512.8 | 150512.8 | bytes_written=2350712.00, mem_bytes_per_inode=264.04 |
| D:ArcTree+WAL-Durable | point_lookup_depth1 | 20000 | 1827518.8 | 0.3 | 0.7 | 1.1 | 2.5 | - |
| D:ArcTree+WAL-Durable | readdir_200 | 200 | 327.0 | 2792.0 | 4664.4 | 6062.8 | 7383.4 | - |
| D:ArcTree+WAL-Durable | single_create_tx | 2000 | 848.7 | 1096.6 | 1567.4 | 2360.2 | 4723.1 | bytes_per_create_tx=1376.67 |
| D:ArcTree+WAL-Durable | point_lookup_depth1 | 2000 | 1284769.1 | 0.4 | 1.1 | 3.9 | 17.1 | read_amp_vs_depth1=1.00 |
| D:ArcTree+WAL-Durable | point_lookup_depth4 | 2000 | 1723989.3 | 0.3 | 0.9 | 1.5 | 2.6 | read_amp_vs_depth1=0.75 |
| D:ArcTree+WAL-Durable | point_lookup_depth16 | 2000 | 1434617.3 | 0.4 | 1.1 | 1.7 | 4.1 | read_amp_vs_depth1=0.90 |
| D:ArcTree+WAL-Durable | point_lookup_depth64 | 2000 | 1205836.2 | 0.4 | 1.3 | 2.2 | 16.3 | read_amp_vs_depth1=1.07 |
| D:ArcTree+WAL-Durable | snapshot_create | 63 | 290.1 | 1030.3 | 1265.5 | 1373.9 | 4135.4 | - |
| D:ArcTree+WAL-Durable | wal_recovery_reopen | 1 | 10.6 | 94120.3 | 94120.3 | 94120.3 | 94120.3 | - |

