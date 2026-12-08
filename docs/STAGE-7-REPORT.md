# HoopaFS Stage 7 Verification Report

- **Phase:** Phase 6 · P2 — Stage 7（分布式文件系统演进 / 分布式演进 Stage C → Stage D）
- **Specifications & ADR:**
  - [Spec 0008](file:///d:/HoopaFS/.grimoire/spec/0008-stage-7-distributed-filesystem-evolution.md)
  - [ADR-0018](file:///d:/HoopaFS/.grimoire/adr/0018-stage-7-distributed-filesystem-evolution.md)
  - [Ticket Set 0008](file:///d:/HoopaFS/.grimoire/ticket/0008-stage-7-distributed-filesystem-evolution/README.md)
- **Stage 7 Exit Gate Suite:** [tests/stage7_exit_gate/main.rs](file:///d:/HoopaFS/tests/stage7_exit_gate/main.rs)

---

## 1. Environment & Scope Notes

- **Host:** Windows x86_64 (`cargo test`, unoptimized + debuginfo profile).
- **Cluster Topologies Verified:**
  1. Deterministic in-process fault-injectable cluster (`InMemoryFaultTransport` with seeded message drops, symmetric partitions, asymmetric links, dropped commit responses triggering `UnknownOutcome`, and bit-flip chunk corruption).
  2. Real loopback TCP HTTP/1.1 multi-node cluster (`HttpClusterTransport` + `fs-server` `/internal/cluster/rpc`, `/internal/cluster/frame` HCLF length-prefixed binary frames, `/v1/cluster/*`, `/v1/sync/bidirectional`, `/v1/sync/auto/*`, `/mcp`).
  3. Standalone / Embedded mode (`open_pool`, `DaemonState::new`) verified to construct with `cluster: None` (zero Raft timers or network hops).

---

## 2. Delivered Components

| Crate / Surface | Stage 7 Deliverables |
| --- | --- |
| [fs-core](file:///d:/HoopaFS/crates/fs-core/Cargo.toml) | Pure Stage 7 contracts in [error.rs](file:///d:/HoopaFS/crates/fs-core/src/error.rs), [types.rs](file:///d:/HoopaFS/crates/fs-core/src/types.rs), [traits.rs](file:///d:/HoopaFS/crates/fs-core/src/traits.rs), [profile.rs](file:///d:/HoopaFS/crates/fs-core/src/profile.rs) (`BackendCapabilities` extensions, `Stage7ClusterRequirements`, `FilesystemProfile::validate_stage7`, `LeaseId`, `FencingToken`, `LeaseGrant`, `LeaseGuard`, `ShardId`, `ShardEpoch`, `ShardMapSnapshot`, `ReadConsistency`, `MutationBounds`, `ConflictPolicy`, `AutoSyncPolicy`, `FsError::{StaleLease, NotLeader, WrongShard, CrossShardNotSupported, QuorumUnavailable}`) with **zero** network/async/DB dependencies. |
| [fs-storage](file:///d:/HoopaFS/crates/fs-storage/Cargo.toml) | Durable `OperationId` idempotency, lease/fencing & `ShardMapSnapshot` WAL/checkpoint persistence in `Route D` ([route_d.rs](file:///d:/HoopaFS/crates/fs-storage/src/metadata/route_d.rs)), `MetadataCoreState::set_shard_namespace` & `PoolId`-namespaced `LogicalLineageId` ([common.rs](file:///d:/HoopaFS/crates/fs-storage/src/metadata/common.rs)); zero dependency on `fs-cluster`. |
| [fs-cluster](file:///d:/HoopaFS/crates/fs-cluster/src/lib.rs) | New cluster crate implementing `ClusterTransport` ([in_memory.rs](file:///d:/HoopaFS/crates/fs-cluster/src/transport/in_memory.rs), [http.rs](file:///d:/HoopaFS/crates/fs-cluster/src/transport/http.rs)), `LeaseManager` ([lease.rs](file:///d:/HoopaFS/crates/fs-cluster/src/lease.rs)), `RemoteMetadataBackend` ([remote_meta.rs](file:///d:/HoopaFS/crates/fs-cluster/src/remote_meta.rs)), Sans-I/O `RaftCore` / `RaftMetadataGroup` over `Route D` `WalOp` ([core.rs](file:///d:/HoopaFS/crates/fs-cluster/src/raft/core.rs), [group.rs](file:///d:/HoopaFS/crates/fs-cluster/src/raft/group.rs)), Volume-granular `ShardNodeMux` / `ShardedMetadataRouter` ([shard/mod.rs](file:///d:/HoopaFS/crates/fs-cluster/src/shard/mod.rs)), `ClusterCoherenceClient` ([coherence.rs](file:///d:/HoopaFS/crates/fs-cluster/src/coherence.rs)), `SharedObjectDataPlane` & `QuorumChunkDataPlane` ([shared_object.rs](file:///d:/HoopaFS/crates/fs-cluster/src/dataplane/shared_object.rs), [quorum_chunk.rs](file:///d:/HoopaFS/crates/fs-cluster/src/dataplane/quorum_chunk.rs)), `FencedGc` ([gc.rs](file:///d:/HoopaFS/crates/fs-cluster/src/gc.rs)), and `open_cluster_pool` ([builder.rs](file:///d:/HoopaFS/crates/fs-cluster/src/builder.rs)). |
| [fs-sync](file:///d:/HoopaFS/crates/fs-sync/src/lib.rs) | `BidirectionalSyncEngine` (`SYN-009`, `SYN-010`, `VER-012`) & `ConflictPolicy` resolution ([bidirectional.rs](file:///d:/HoopaFS/crates/fs-sync/src/bidirectional.rs)) and bounded `AutoSyncScheduler` (`SYN-011`) ([scheduler.rs](file:///d:/HoopaFS/crates/fs-sync/src/scheduler.rs)). |
| [fs-server](file:///d:/HoopaFS/crates/fs-server/src/lib.rs) & [fs-cli](file:///d:/HoopaFS/crates/fs-cli/src/lib.rs) | Optional `ClusterServerRuntime` ([state.rs](file:///d:/HoopaFS/crates/fs-server/src/state.rs)), `/internal/cluster/*`, `/v1/cluster/*`, `/v1/sync/bidirectional`, `/v1/sync/auto/*` HTTP routes ([cluster_plane.rs](file:///d:/HoopaFS/crates/fs-server/src/http/cluster_plane.rs)), Stage 7 error codes ([middleware.rs](file:///d:/HoopaFS/crates/fs-server/src/http/middleware.rs)), 6 RBAC-enforced MCP tools ([tools.rs](file:///d:/HoopaFS/crates/fs-server/src/mcp/tools.rs)), and CLI subcommands `cluster`, `lease`, `shard`, `sync bidirectional`, `auto-sync` ([stage7.rs](file:///d:/HoopaFS/crates/fs-cli/src/stage7.rs)). |

---

## 3. Observed Test Execution Results

### 3.1 Dedicated Stage 7 Exit Gate (`cargo test --test stage7_exit_gate -- --nocapture`)

Result: **10 passed, 0 failed, 0 ignored** (standalone run: `0.56s`; workspace run: `0.25s`).

| Test Scenario | Coverage & Invariants Verified | Status |
| --- | --- | --- |
| `e2e_01_symmetric_partition_and_split_brain_fencing` | 5-node symmetric 2 vs 3 partition; majority elects higher-term leader and commits; minority cannot commit; stale `FencingToken` fails closed (`StaleLease`); healed cluster converges to identical `state_hash()` | `ok` |
| `e2e_02_asymmetric_partition_prevote_and_single_step_membership` | Asymmetric one-way link disruption without term inflation (`PreVote`), single-step `add_voter` catch-up, and `remove_voter` membership transition | `ok` |
| `e2e_03_lease_expiry_and_monotonic_fencing_token` | `ManualLeaseClock` lease expiration, monotonic `FencingToken` increment on replacement, and old holder rejection (`StaleLease` / `EFENCED`) | `ok` |
| `e2e_04_dropped_ack_unknown_failover_idempotency_inv024` | Dropped commit response ack -> `UnknownOutcome` -> leader failover -> `lookup_operation` recovery + payload-digest mismatch rejection (`OperationDigestMismatch`, `INV-024`) | `ok` |
| `e2e_05_raft_install_snapshot_lagging_node_catchup` | Lagging follower catches up across compacted log via checkpoint-backed `InstallSnapshot` to identical `state_hash()` and file tree | `ok` |
| `e2e_06_volume_sharding_stale_epoch_refresh_and_exdev_inv025` | `N=2` Volume sharding, stale `ShardEpoch` map refresh, and cross-Volume atomic plan fail-closed `CrossShardNotSupported` (`EXDEV`, `INV-025`) | `ok` |
| `e2e_07_distributed_data_plane_shared_object_and_quorum_read_repair` | `SharedObjectDataPlane` over `OpenDalBlobStore` fenced staging/orphan cleanup + `QuorumChunkDataPlane` (`N=3, W=2, R=2`) bit-flip BLAKE3 read-repair & `<W` `QuorumUnavailable` | `ok` |
| `e2e_08_fenced_gc_stale_lease_and_reader_pin_inv009_inv022_inv023` | `FencedGc` stale-lease rejection, `ReaderPinRegistry` deferral (`deferred_pinned == 1`), post-drop reclamation, and `INV-022` no-resurrection guard | `ok` |
| `e2e_09_multi_client_linearizability_and_rollback_estale_inv013_inv029` | Multi-client linearizable read visibility + branch rollback `StaleEpoch` (`ESTALE`) & dirty buffer purge (`INV-013`, `INV-029`) | `ok` |
| `e2e_10_bidirectional_sync_conflict_convergence_loopback_server_cli_and_standalone_regression` | `BidirectionalSyncEngine` (`AutoMergeOrStage`, `FailAndStage` `INV-015`/`INV-016`, `DuplicateConflictCopy`), `AutoSyncScheduler` cycle, loopback `fs-server`/`fs-cli`, and standalone `DaemonState::new` (`cluster.is_none()`) | `ok` |

### 3.2 Full Workspace Suite (`cargo test --workspace`)

Total across all crates and exit gates: **179 passed, 0 failed, 1 ignored** (`fast_path_throttle_latency_bench`, pre-existing ignored benchmark in `stage4_exit_gate`), exit code `0`:

- `fs-core` (`contracts.rs`): **12 passed, 0 failed** (including `fs_core_has_zero_forbidden_dependencies`, `stage7_capabilities_backward_compat_and_fail_closed_validation`)
- `fs-crypto` (`crypto_tests.rs`): **9 passed, 0 failed**
- `fs-storage` (`stage2_t0001_isolation`, `stage2_t0002_overlay`, `stage4_t0002_hardlink`, `stage4_t0003_posix_ext`, `stage5_t0004_live_crypto` [121.71s], `stage6_wave1`, `stage6_wave2`, `t0001_lock_fault`, `t0002_t0003_storage`, `t0004_txg`, `t0005_managed_fastpath`, `t0006_version_agent`, `t0007_maintenance`): **28 passed, 0 failed**
- `fs-cluster` (`t0002_stage7a` [3], `t0003_raft` [2], `t0004_t0005_cluster` [3]): **8 passed, 0 failed**
- `fs-sync` (`t0005_diff_merge` [4], `t0006_bidirectional` [2], `t0006_sync` [8]): **14 passed, 0 failed**
- `fs-image` (`lib` [25], `encrypted_pfs` [5], `stage6_pfs` [2]): **32 passed, 0 failed**
- `fs-platform` (`lib` [14], `passthrough` [9]): **23 passed, 0 failed**
- `fs-server` (`stage5_server` [2], `stage7_cluster_server` [1], `t0004_runtime_auth` [1], `t0005_mcp` [1], `t0006_portable_image` [1], `t0007_http` [2]): **8 passed, 0 failed**
- `fs-cli` (`stage5_cli` [1], `stage7_cli` [1], `t0006_image_backup_cli` [1], `t0008_cli` [3]): **6 passed, 0 failed**
- Workspace exit gates (`tests/`): `conformance` (1), `integration` (2), `recovery` (3), `stage2_exit_gate` (2), `stage3_exit_gate` (6), `stage4_exit_gate` (3 passed, 1 ignored), `stage5_exit_gate` (6), `stage6_exit_gate` (5), `stage7_exit_gate` (10): **38 passed, 0 failed, 1 ignored**
