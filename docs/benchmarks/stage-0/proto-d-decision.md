# Stage 0B Prototype D: Lazy Fork, Ephemeral Turn Checkpoint & apply_batch

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_workspace_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Volatile

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| WorkspaceMgr-RouteD-Volatile | fork_1000_agents | 1000 | 4770.5 | 121.6 | 224.5 | 316.4 | 433.2 | mem_bytes_per_workspace=448.00 |
| WorkspaceMgr-RouteD-Volatile | apply_batch_2_files | 1000 | 4769.5 | 34.4 | 148.9 | 218.8 | 569.6 | - |
| WorkspaceMgr-RouteD-Volatile | ephemeral_checkpoint_create | 1000 | 4769.3 | 0.3 | 2.2 | 13.3 | 45.5 | - |
| WorkspaceMgr-RouteD-Volatile | ephemeral_checkpoint_rollback | 1000 | 4769.1 | 3.5 | 7.1 | 11.4 | 26.3 | - |
| WorkspaceMgr-RouteD-Volatile | ephemeral_commit_snapshot | 500 | 2384.5 | 0.3 | 0.7 | 1.0 | 18.6 | - |
| WorkspaceMgr-RouteD-Volatile | ephemeral_discard | 500 | 2384.4 | 0.1 | 0.3 | 0.6 | 0.9 | - |

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| WorkspaceMgr-RouteD-Writeback | fork_1000_agents | 1000 | 3845.6 | 133.1 | 263.7 | 352.2 | 620.4 | mem_bytes_per_workspace=448.00 |
| WorkspaceMgr-RouteD-Writeback | apply_batch_2_files | 1000 | 3845.4 | 76.1 | 211.0 | 362.4 | 662.1 | - |
| WorkspaceMgr-RouteD-Writeback | ephemeral_checkpoint_create | 1000 | 3845.3 | 0.7 | 4.1 | 11.3 | 73.0 | - |
| WorkspaceMgr-RouteD-Writeback | ephemeral_checkpoint_rollback | 1000 | 3845.1 | 4.7 | 10.1 | 14.4 | 36.9 | - |
| WorkspaceMgr-RouteD-Writeback | ephemeral_commit_snapshot | 500 | 1922.5 | 0.8 | 2.5 | 4.8 | 348.4 | - |
| WorkspaceMgr-RouteD-Writeback | ephemeral_discard | 500 | 1922.5 | 0.2 | 1.0 | 1.8 | 114.6 | - |

