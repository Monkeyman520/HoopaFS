# Stage 0A Prototype B: Single Pool Writer, Group Commit & TXG Barrier

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_txg_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Volatile

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| RouteD-Volatile | workers_1_branches_1 | 150 | 17829.1 | 31.8 | 126.2 | 165.5 | 586.8 | avg_batch_size=1.00, conflict_rate=0.00, mean_queue_wait_us=18.60, workers=1.00 |
| RouteD-Volatile | workers_4_branches_1 | 600 | 50399.8 | 38.8 | 154.6 | 544.5 | 2120.1 | avg_batch_size=1.91, conflict_rate=0.00, mean_queue_wait_us=34.80, workers=4.00 |
| RouteD-Volatile | workers_16_branches_1 | 2400 | 61995.5 | 212.1 | 449.1 | 958.6 | 1132.3 | avg_batch_size=13.41, conflict_rate=0.00, mean_queue_wait_us=224.64, workers=16.00 |
| RouteD-Volatile | workers_64_branches_1 | 9600 | 62433.0 | 821.8 | 1903.0 | 4197.9 | 5267.5 | avg_batch_size=57.83, conflict_rate=0.00, mean_queue_wait_us=979.80, workers=64.00 |

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| RouteD+WAL-Writeback | workers_1_branches_1 | 150 | 17602.9 | 20.8 | 107.4 | 329.5 | 345.0 | avg_batch_size=1.00, conflict_rate=0.00, mean_queue_wait_us=12.28, workers=1.00 |
| RouteD+WAL-Writeback | workers_4_branches_1 | 600 | 50890.2 | 56.5 | 177.1 | 255.8 | 508.2 | avg_batch_size=2.59, conflict_rate=0.00, mean_queue_wait_us=45.20, workers=4.00 |
| RouteD+WAL-Writeback | workers_16_branches_1 | 2400 | 57019.2 | 236.3 | 571.5 | 927.0 | 1075.4 | avg_batch_size=13.33, conflict_rate=0.00, mean_queue_wait_us=241.88, workers=16.00 |
| RouteD+WAL-Writeback | workers_64_branches_1 | 9600 | 51600.9 | 966.3 | 2577.1 | 3796.7 | 4501.6 | avg_batch_size=58.18, conflict_rate=0.00, mean_queue_wait_us=1178.23, workers=64.00 |

## Durability: Durable

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| RouteD+WAL-GroupCommit-Durable-TXG | workers_1_branches_1 | 150 | 468.9 | 2457.7 | 3536.9 | 5399.1 | 10576.0 | avg_batch_size=1.00, conflict_rate=0.00, mean_queue_wait_us=1988.35, workers=1.00 |
| RouteD+WAL-PerOp-Durable-TXG | workers_1_branches_1 | 50 | 524.6 | 1356.8 | 3720.0 | 4649.5 | 4649.5 | avg_batch_size=1.00, conflict_rate=0.00, mean_queue_wait_us=82.79, workers=1.00 |
| MutableHead+redb-Durable-TXG | workers_1_branches_1 | 30 | 154.7 | 6189.5 | 8116.8 | 8562.9 | 8562.9 | avg_batch_size=1.00, conflict_rate=0.00, mean_queue_wait_us=2890.50, workers=1.00 |
| RouteD+WAL-GroupCommit-Durable-TXG | workers_4_branches_1 | 600 | 1850.8 | 2364.0 | 3645.2 | 5349.1 | 5752.8 | avg_batch_size=3.97, conflict_rate=0.00, mean_queue_wait_us=2062.42, workers=4.00 |
| RouteD+WAL-PerOp-Durable-TXG | workers_4_branches_1 | 200 | 476.6 | 7716.5 | 12991.3 | 13733.8 | 16164.5 | avg_batch_size=3.92, conflict_rate=0.00, mean_queue_wait_us=6185.22, workers=4.00 |
| MutableHead+redb-Durable-TXG | workers_4_branches_1 | 120 | 227.6 | 16418.2 | 23663.6 | 49089.6 | 49541.2 | avg_batch_size=3.87, conflict_rate=0.00, mean_queue_wait_us=13589.09, workers=4.00 |
| RouteD+WAL-GroupCommit-Durable-TXG | workers_16_branches_1 | 2400 | 10342.1 | 1291.6 | 2833.6 | 4701.3 | 5077.3 | avg_batch_size=15.89, conflict_rate=0.00, mean_queue_wait_us=1493.97, workers=16.00 |
| RouteD+WAL-PerOp-Durable-TXG | workers_16_branches_1 | 800 | 799.1 | 19688.3 | 23942.1 | 27464.9 | 29000.3 | avg_batch_size=15.38, conflict_rate=0.00, mean_queue_wait_us=18550.41, workers=16.00 |
| MutableHead+redb-Durable-TXG | workers_16_branches_1 | 480 | 589.1 | 26846.8 | 33300.5 | 38401.5 | 39835.7 | avg_batch_size=15.48, conflict_rate=0.00, mean_queue_wait_us=25069.93, workers=16.00 |
| RouteD+WAL-GroupCommit-Durable-TXG | workers_64_branches_1 | 9600 | 26930.7 | 2032.6 | 4018.2 | 4547.9 | 6343.5 | avg_batch_size=63.16, conflict_rate=0.00, mean_queue_wait_us=2309.90, workers=64.00 |
| RouteD+WAL-PerOp-Durable-TXG | workers_64_branches_1 | 3200 | 807.6 | 78637.0 | 88395.8 | 99285.0 | 100922.7 | avg_batch_size=61.54, conflict_rate=0.00, mean_queue_wait_us=77094.29, workers=64.00 |
| MutableHead+redb-Durable-TXG | workers_64_branches_1 | 1920 | 581.5 | 107483.5 | 133690.2 | 163776.4 | 171394.7 | avg_batch_size=60.00, conflict_rate=0.00, mean_queue_wait_us=106307.52, workers=64.00 |

