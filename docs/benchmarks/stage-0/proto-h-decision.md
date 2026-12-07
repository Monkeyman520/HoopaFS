# Stage 0B Prototype H: Remote Simulation, Transaction Caps & Unknown Idempotency

- **Host:** `windows / x86_64` (8 logical threads)
- **Tier:** `decision` | **Seed:** `20261207`
- **Command:** `D:\HoopaFS\prototypes\target\release\proto_remote_bench.exe --tier decision --seed 20261207 --out docs/benchmarks/stage-0`

> Results are grouped strictly by durability tier (`Volatile` / `Writeback` / `Durable`). Cross-durability comparisons are prohibited.

## Durability: Writeback

| Engine / Variant | Workload | Ops | OPS/s | P50 (us) | P95 (us) | P99 (us) | P999 (us) | Extra Metrics |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| RemoteSim-rtt0ms-drop0.00 | idempotent_commit_with_unknown_retry | 40 | 86975.4 | 6.3 | 9.8 | 51.3 | 51.3 | drop_prob=0.00, idempotent_hits=0.00, rtt_ms=0.00, unknown_outcomes=0.00 |
| RemoteSim-rtt0ms-drop0.25 | idempotent_commit_with_unknown_retry | 40 | 113282.4 | 5.7 | 18.1 | 20.0 | 20.0 | drop_prob=0.25, idempotent_hits=12.00, rtt_ms=0.00, unknown_outcomes=12.00 |
| RemoteSim-rtt5ms-drop0.00 | idempotent_commit_with_unknown_retry | 40 | 170.5 | 5695.8 | 6543.5 | 6891.1 | 6891.1 | drop_prob=0.00, idempotent_hits=0.00, rtt_ms=5.00, unknown_outcomes=0.00 |
| RemoteSim-rtt5ms-drop0.25 | idempotent_commit_with_unknown_retry | 40 | 129.2 | 6435.9 | 11992.5 | 12039.4 | 12039.4 | drop_prob=0.25, idempotent_hits=13.00, rtt_ms=5.00, unknown_outcomes=13.00 |
| RemoteSim-rtt25ms-drop0.00 | idempotent_commit_with_unknown_retry | 40 | 38.5 | 25775.4 | 26624.7 | 29970.8 | 29970.8 | drop_prob=0.00, idempotent_hits=0.00, rtt_ms=25.00, unknown_outcomes=0.00 |
| RemoteSim-rtt25ms-drop0.25 | idempotent_commit_with_unknown_retry | 40 | 29.2 | 26358.4 | 51833.2 | 52279.2 | 52279.2 | drop_prob=0.25, idempotent_hits=13.00, rtt_ms=25.00, unknown_outcomes=13.00 |

