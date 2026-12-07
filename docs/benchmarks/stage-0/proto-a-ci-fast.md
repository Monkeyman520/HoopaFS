# Stage 0A Prototype A: 4-Way Metadata Engine Comparison

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `ci-fast` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_meta_bench.exe --tier ci-fast --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Volatile

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-Mem | populate_files | 1000 | 632311.1 | 1581.5 | 1581.5 | 1581.5 | 1581.5 | bytes_written=212643.00, mem_bytes_per_inode=340.55 |
| A:MVCC-Mem | point_lookup_depth1 | 2000 | 659870.0 | 1.0 | 2.0 | 2.6 | 17.6 | - |
| A:MVCC-Mem | readdir_200 | 50 | 1147.2 | 737.4 | 1415.9 | 1954.9 | 1954.9 | - |
| A:MVCC-Mem | single_create_tx | 500 | 220196.4 | 3.7 | 5.1 | 13.1 | 21.6 | bytes_per_create_tx=275.80 |
| A:MVCC-Mem | point_lookup_depth1 | 500 | 693577.5 | 1.2 | 1.7 | 1.9 | 2.1 | read_amp_vs_depth1=1.00 |
| A:MVCC-Mem | point_lookup_depth4 | 500 | 240199.8 | 3.8 | 4.5 | 5.3 | 17.6 | read_amp_vs_depth1=2.89 |
| A:MVCC-Mem | point_lookup_depth16 | 500 | 49710.7 | 14.6 | 35.2 | 66.7 | 594.7 | read_amp_vs_depth1=13.95 |
| A:MVCC-Mem | snapshot_create | 15 | 1149.7 | 1.2 | 1.8 | 1.9 | 1.9 | - |
| C:MutableHead-Mem | populate_files | 1000 | 541008.4 | 1848.4 | 1848.4 | 1848.4 | 1848.4 | bytes_written=243894.00, mem_bytes_per_inode=371.61 |
| C:MutableHead-Mem | point_lookup_depth1 | 2000 | 1505910.7 | 0.5 | 0.6 | 1.1 | 1.2 | - |
| C:MutableHead-Mem | readdir_200 | 50 | 1640.5 | 478.8 | 1242.3 | 1812.5 | 1812.5 | - |
| C:MutableHead-Mem | single_create_tx | 500 | 215926.8 | 3.9 | 5.4 | 12.3 | 24.5 | bytes_per_create_tx=357.41 |
| C:MutableHead-Mem | point_lookup_depth1 | 500 | 1049538.2 | 0.7 | 0.9 | 1.3 | 1.8 | read_amp_vs_depth1=1.00 |
| C:MutableHead-Mem | point_lookup_depth4 | 500 | 101008.1 | 7.4 | 13.2 | 45.1 | 423.2 | read_amp_vs_depth1=10.39 |
| C:MutableHead-Mem | point_lookup_depth16 | 500 | 52962.7 | 18.1 | 20.6 | 23.8 | 31.8 | read_amp_vs_depth1=19.82 |
| C:MutableHead-Mem | snapshot_create | 15 | 996.1 | 1.8 | 3.9 | 23.6 | 23.6 | - |
| B:CoWTree-Mem | populate_files | 1000 | 29337.4 | 34086.2 | 34086.2 | 34086.2 | 34086.2 | bytes_written=5090264.00, mem_bytes_per_inode=5410.96 |
| B:CoWTree-Mem | point_lookup_depth1 | 2000 | 114214.6 | 7.6 | 13.6 | 18.8 | 46.1 | - |
| B:CoWTree-Mem | readdir_200 | 50 | 2012.9 | 449.5 | 715.3 | 935.7 | 935.7 | - |
| B:CoWTree-Mem | single_create_tx | 500 | 15013.5 | 57.9 | 121.1 | 201.6 | 353.4 | bytes_per_create_tx=5803.62 |
| B:CoWTree-Mem | point_lookup_depth1 | 500 | 145100.0 | 6.4 | 7.5 | 9.4 | 24.7 | read_amp_vs_depth1=1.00 |
| B:CoWTree-Mem | point_lookup_depth4 | 500 | 126591.9 | 6.4 | 11.4 | 16.4 | 79.0 | read_amp_vs_depth1=1.15 |
| B:CoWTree-Mem | point_lookup_depth16 | 500 | 97255.5 | 8.9 | 19.8 | 29.2 | 79.4 | read_amp_vs_depth1=1.49 |
| B:CoWTree-Mem | snapshot_create | 15 | 1155.9 | 1.5 | 4.0 | 14.6 | 14.6 | - |
| D:ArcTree-Volatile | populate_files | 1000 | 57071.4 | 17521.9 | 17521.9 | 17521.9 | 17521.9 | bytes_written=0.00, mem_bytes_per_inode=264.45 |
| D:ArcTree-Volatile | point_lookup_depth1 | 2000 | 2224199.3 | 0.2 | 0.3 | 0.6 | 0.9 | - |
| D:ArcTree-Volatile | readdir_200 | 50 | 3845.7 | 233.0 | 380.8 | 452.0 | 452.0 | - |
| D:ArcTree-Volatile | single_create_tx | 500 | 37273.9 | 17.6 | 59.2 | 129.9 | 517.9 | bytes_per_create_tx=0.00 |
| D:ArcTree-Volatile | point_lookup_depth1 | 500 | 1173158.1 | 0.2 | 2.5 | 4.6 | 7.3 | read_amp_vs_depth1=1.00 |
| D:ArcTree-Volatile | point_lookup_depth4 | 500 | 2270663.0 | 0.2 | 0.3 | 0.8 | 1.3 | read_amp_vs_depth1=0.52 |
| D:ArcTree-Volatile | point_lookup_depth16 | 500 | 2227171.5 | 0.2 | 0.3 | 0.5 | 9.1 | read_amp_vs_depth1=0.53 |
| D:ArcTree-Volatile | snapshot_create | 15 | 14573.0 | 0.1 | 1.4 | 1.9 | 1.9 | - |

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-SQLite-NORMAL | populate_files | 1000 | 216104.1 | 4627.4 | 4627.4 | 4627.4 | 4627.4 | bytes_written=498528.00, mem_bytes_per_inode=0.00 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth1 | 2000 | 86606.0 | 8.9 | 18.0 | 40.4 | 125.1 | - |
| A:MVCC-SQLite-NORMAL | readdir_200 | 50 | 808.2 | 1083.5 | 1951.9 | 2146.4 | 2146.4 | - |
| A:MVCC-SQLite-NORMAL | single_create_tx | 500 | 6013.8 | 96.5 | 244.9 | 1241.5 | 7702.0 | bytes_per_create_tx=8406.70 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth1 | 500 | 87674.7 | 9.7 | 16.6 | 28.7 | 43.0 | read_amp_vs_depth1=1.00 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth4 | 500 | 27114.4 | 34.1 | 50.6 | 74.2 | 146.8 | read_amp_vs_depth1=3.23 |
| A:MVCC-SQLite-NORMAL | point_lookup_depth16 | 500 | 5577.9 | 137.5 | 290.5 | 449.0 | 4730.0 | read_amp_vs_depth1=15.72 |
| A:MVCC-SQLite-NORMAL | snapshot_create | 15 | 127.3 | 31.5 | 88.7 | 841.4 | 841.4 | - |
| D:ArcTree+WAL-Writeback | populate_files | 1000 | 65519.6 | 15262.6 | 15262.6 | 15262.6 | 15262.6 | bytes_written=233428.00, mem_bytes_per_inode=264.45 |
| D:ArcTree+WAL-Writeback | point_lookup_depth1 | 2000 | 2047711.7 | 0.3 | 0.4 | 0.6 | 1.0 | - |
| D:ArcTree+WAL-Writeback | readdir_200 | 50 | 3718.4 | 242.6 | 369.0 | 390.9 | 390.9 | - |
| D:ArcTree+WAL-Writeback | single_create_tx | 500 | 67881.3 | 11.2 | 34.2 | 48.5 | 60.4 | bytes_per_create_tx=298.80 |
| D:ArcTree+WAL-Writeback | point_lookup_depth1 | 500 | 1909854.9 | 0.3 | 0.5 | 0.8 | 1.3 | read_amp_vs_depth1=1.00 |
| D:ArcTree+WAL-Writeback | point_lookup_depth4 | 500 | 2075550.0 | 0.3 | 0.3 | 0.3 | 0.9 | read_amp_vs_depth1=0.92 |
| D:ArcTree+WAL-Writeback | point_lookup_depth16 | 500 | 2081598.7 | 0.3 | 0.3 | 0.3 | 0.9 | read_amp_vs_depth1=0.92 |
| D:ArcTree+WAL-Writeback | snapshot_create | 15 | 17647.1 | 0.3 | 1.4 | 2.0 | 2.0 | - |
| D:ArcTree+WAL-Writeback | wal_recovery_reopen | 1 | 24.8 | 40401.4 | 40401.4 | 40401.4 | 40401.4 | - |

## Durability: Durable

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| A:MVCC-redb | populate_files | 1000 | 99550.0 | 10045.2 | 10045.2 | 10045.2 | 10045.2 | bytes_written=1589248.00, mem_bytes_per_inode=0.00 |
| A:MVCC-redb | point_lookup_depth1 | 2000 | 174404.4 | 4.2 | 9.2 | 12.6 | 44.6 | - |
| A:MVCC-redb | readdir_200 | 50 | 1121.2 | 814.6 | 1265.4 | 1414.5 | 1414.5 | - |
| A:MVCC-redb | single_create_tx | 500 | 620.3 | 1339.1 | 2862.5 | 4583.1 | 5420.3 | bytes_per_create_tx=0.00 |
| A:MVCC-redb | point_lookup_depth1 | 500 | 151130.5 | 5.2 | 13.2 | 28.2 | 40.4 | read_amp_vs_depth1=1.00 |
| A:MVCC-redb | point_lookup_depth4 | 500 | 59881.0 | 13.2 | 24.9 | 33.7 | 644.0 | read_amp_vs_depth1=2.52 |
| A:MVCC-redb | point_lookup_depth16 | 500 | 15060.7 | 51.3 | 107.9 | 149.2 | 317.1 | read_amp_vs_depth1=10.03 |
| A:MVCC-redb | snapshot_create | 15 | 126.5 | 1245.6 | 3099.5 | 4551.0 | 4551.0 | - |
| A:MVCC-SQLite-FULL | populate_files | 1000 | 98489.2 | 10153.4 | 10153.4 | 10153.4 | 10153.4 | bytes_written=498528.00, mem_bytes_per_inode=0.00 |
| A:MVCC-SQLite-FULL | point_lookup_depth1 | 2000 | 100028.5 | 8.7 | 13.9 | 24.8 | 58.3 | - |
| A:MVCC-SQLite-FULL | readdir_200 | 50 | 973.8 | 970.8 | 1214.0 | 1565.0 | 1565.0 | - |
| A:MVCC-SQLite-FULL | single_create_tx | 500 | 634.5 | 1358.7 | 2725.7 | 4642.0 | 5513.0 | bytes_per_create_tx=8406.70 |
| A:MVCC-SQLite-FULL | point_lookup_depth1 | 500 | 97791.9 | 8.9 | 14.1 | 23.9 | 43.1 | read_amp_vs_depth1=1.00 |
| A:MVCC-SQLite-FULL | point_lookup_depth4 | 500 | 20600.5 | 44.1 | 73.4 | 120.9 | 706.3 | read_amp_vs_depth1=4.75 |
| A:MVCC-SQLite-FULL | point_lookup_depth16 | 500 | 6721.0 | 127.6 | 226.7 | 348.8 | 1137.6 | read_amp_vs_depth1=14.55 |
| A:MVCC-SQLite-FULL | snapshot_create | 15 | 87.4 | 1205.4 | 2378.4 | 2861.5 | 2861.5 | - |
| B:CoWTree-redb | populate_files | 1000 | 9848.1 | 101542.9 | 101542.9 | 101542.9 | 101542.9 | bytes_written=17379328.00, mem_bytes_per_inode=0.00 |
| B:CoWTree-redb | point_lookup_depth1 | 2000 | 74661.4 | 11.6 | 20.2 | 36.7 | 119.1 | - |
| B:CoWTree-redb | readdir_200 | 50 | 1948.0 | 466.2 | 714.6 | 1118.4 | 1118.4 | - |
| B:CoWTree-redb | single_create_tx | 500 | 520.3 | 1644.2 | 3476.0 | 5177.1 | 9895.8 | bytes_per_create_tx=0.00 |
| B:CoWTree-redb | point_lookup_depth1 | 500 | 77761.7 | 12.3 | 14.3 | 18.9 | 37.1 | read_amp_vs_depth1=1.00 |
| B:CoWTree-redb | point_lookup_depth4 | 500 | 52307.8 | 18.8 | 24.7 | 56.1 | 170.9 | read_amp_vs_depth1=1.49 |
| B:CoWTree-redb | point_lookup_depth16 | 500 | 60879.8 | 12.8 | 23.6 | 27.1 | 95.1 | read_amp_vs_depth1=1.28 |
| B:CoWTree-redb | snapshot_create | 15 | 160.4 | 1394.2 | 3050.8 | 3635.5 | 3635.5 | - |
| C:MutableHead-redb | populate_files | 1000 | 67259.9 | 14867.7 | 14867.7 | 14867.7 | 14867.7 | bytes_written=1589248.00, mem_bytes_per_inode=0.00 |
| C:MutableHead-redb | point_lookup_depth1 | 2000 | 299656.9 | 2.6 | 5.0 | 8.5 | 71.6 | - |
| C:MutableHead-redb | readdir_200 | 50 | 1454.4 | 583.4 | 1150.8 | 1576.8 | 1576.8 | - |
| C:MutableHead-redb | single_create_tx | 500 | 568.6 | 1393.3 | 3021.4 | 4800.7 | 36451.2 | bytes_per_create_tx=0.00 |
| C:MutableHead-redb | point_lookup_depth1 | 500 | 268024.7 | 2.8 | 5.1 | 12.0 | 64.9 | read_amp_vs_depth1=1.00 |
| C:MutableHead-redb | point_lookup_depth4 | 500 | 49080.2 | 16.8 | 30.7 | 43.0 | 81.9 | read_amp_vs_depth1=5.46 |
| C:MutableHead-redb | point_lookup_depth16 | 500 | 12848.7 | 68.2 | 124.0 | 174.8 | 252.3 | read_amp_vs_depth1=20.86 |
| C:MutableHead-redb | snapshot_create | 15 | 131.1 | 1400.9 | 1880.1 | 2441.8 | 2441.8 | - |
| D:ArcTree+WAL-Durable | populate_files | 1000 | 57889.1 | 17274.4 | 17274.4 | 17274.4 | 17274.4 | bytes_written=233428.00, mem_bytes_per_inode=264.45 |
| D:ArcTree+WAL-Durable | point_lookup_depth1 | 2000 | 2019182.2 | 0.3 | 0.4 | 0.7 | 1.3 | - |
| D:ArcTree+WAL-Durable | readdir_200 | 50 | 3673.6 | 240.3 | 413.2 | 608.9 | 608.9 | - |
| D:ArcTree+WAL-Durable | single_create_tx | 500 | 838.9 | 1083.5 | 1822.3 | 2699.2 | 4305.4 | bytes_per_create_tx=298.80 |
| D:ArcTree+WAL-Durable | point_lookup_depth1 | 500 | 1436368.9 | 0.3 | 1.0 | 1.9 | 3.4 | read_amp_vs_depth1=1.00 |
| D:ArcTree+WAL-Durable | point_lookup_depth4 | 500 | 1684636.1 | 0.3 | 0.7 | 1.1 | 2.6 | read_amp_vs_depth1=0.85 |
| D:ArcTree+WAL-Durable | point_lookup_depth16 | 500 | 1794687.7 | 0.3 | 0.9 | 1.5 | 2.3 | read_amp_vs_depth1=0.80 |
| D:ArcTree+WAL-Durable | snapshot_create | 15 | 260.7 | 1042.4 | 1460.6 | 3260.3 | 3260.3 | - |
| D:ArcTree+WAL-Durable | wal_recovery_reopen | 1 | 31.2 | 32055.3 | 32055.3 | 32055.3 | 32055.3 | - |

