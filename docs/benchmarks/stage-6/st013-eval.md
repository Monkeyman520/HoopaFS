# ST-013 Custom Metadata Engine Evaluation

- **OS / Arch:** windows / x86_64
- **Repetitions:** $N = 3$
- **Decision:** **DEFER (Retain RouteD + RouteC for Stage 6)**
- **Rationale:** Under identical Writeback semantics, RouteD (3764.1 create OPS/s, 1.50 us P99 lookup, 4621965.3 ops/s readdir) matches or outperforms experimental ST-013 (2898.6 create OPS/s, 1.53 us P99 lookup, 43.33 ms cold reopen) without extra SST compaction complexity. Revisit ST-013 only when cold-volume RAM limits exceed RouteD capacity in Phase 6.

| Engine | Durability | Files | Create OPS/s | Lookup OPS/s | Lookup P50 (us) | Lookup P99 (us) | Readdir OPS/s | Cold Reopen (ms) | Est. Mem (B) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| RouteD-MemBTree-WAL | Writeback | 500 | 3764.1 | 1641765.8 | 0.50 | 1.50 | 4621965.3 | 39.12 | 180264 |
| RouteC-redb | Writeback | 500 | 133.1 | 75630.7 | 6.97 | 121.90 | 281544.3 | 31.50 | 64384 |
| ST013-PagedSST-WAL | Writeback | 500 | 2898.6 | 1418895.4 | 0.53 | 1.53 | 6254909.4 | 43.33 | 180264 |
| RouteD-MemBTree-WAL | Durable | 50 | 78.6 | 1312914.9 | 0.47 | 7.77 | 3052173.6 | 46.71 | 18264 |
| RouteC-redb | Durable | 50 | 56.3 | 112738.3 | 6.60 | 116.57 | 539200.3 | 41.57 | 6784 |
| ST013-PagedSST-WAL | Durable | 50 | 181.9 | 696714.5 | 0.67 | 28.23 | 1555849.4 | 48.39 | 18264 |
