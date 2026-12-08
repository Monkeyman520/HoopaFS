# T0006: Unidirectional Sync, FastCDC/Rsync Delta, Resumable Checkpoints, Throttling, and Transports

**Status:** Done
**Track:** Stage 5B (Sync, Merge & Desktop Platform)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`crates/fs-sync` delivers unidirectional Full Sync (`SYN-003`), Snapshot Incremental Sync (`SYN-004`), Missing Blob Transfer (`SYN-005`), optional FastCDC (`SYN-012`) & rsync-like rolling-checksum delta (`SYN-008`), durable resumable checkpoints (`SYN-006`), bandwidth/concurrency limits (`SYN-007`), and transport-agnostic `SyncTransport` (in-process Pool-to-Pool + fault-injection wrapper) enforcing `INV-015`.

## Scope & Files

- `crates/fs-sync/src/delta.rs` — implement configurable `FastCdcChunker` (`min=16KiB, avg=64KiB, max=256KiB` defaults, `SYN-012`) and `RsyncRollingDelta` (`Adler32`-style rolling checksum + `BLAKE3` strong block signature + bounded delta reconstruction, `SYN-008`), with byte-identical verification.
- `crates/fs-sync/src/transport.rs` — define `SyncTransport` trait (`negotiate`, `fetch_commit_graph`, `fetch_missing_blobs`, `fetch_delta_plan`, `upload_or_stage_batch`, `publish_sync`) and implement `LocalPoolSyncTransport` (direct Pool-to-Pool embedded sync) plus `FaultInjectingSyncTransport` for deterministic drop/interrupt testing.
- `crates/fs-sync/src/checkpoint.rs` — implement durable `SyncCheckpointStore` recording `(sync_id, source_commit, target_branch, expected_target_head, completed_blobs, completed_chunks)` for crash/disconnect resumption (`SYN-006`).
- `crates/fs-sync/src/engine.rs` — implement `SyncEngine` executing `Negotiate -> Plan -> Transfer -> Verify -> Stage -> Publish`:
  - Full Sync (`SYN-003`) when no shared `SyncAnchor` / ancestor exists;
  - Snapshot Incremental Sync (`SYN-004`) computing minimal commit closure & `Missing Blob Transfer` (`SYN-005`) or optional `FastCDC`/rsync delta for modified large extents;
  - Token-bucket bandwidth cap + bounded concurrent transfer semaphore (`SYN-007`);
  - Pre-publish check verifying target `(HEAD, BranchEpoch)` matches negotiation (`INV-015`) and atomically advancing `SyncAnchor` (`SYN-002`) + emitting `AuditEvent`s.

## Approach

- Treat every transferred object and reconstructed delta file as `Staged` and verify its BLAKE3 digest (and encrypted `.pfs`/blob integrity if applicable) before staging target metadata; abort on hash mismatch or target divergence without touching target `HEAD` (`INV-015`).
- Keep `crates/fs-sync` transport logic async-friendly or cleanly sync-adaptable without binding `fs-core` to `Tokio`; HTTP client/server `SyncTransport` wiring lands in `T0008`.

## Dependencies and Coordination

- **Blocked by:** `T0005`.
- **Blocks:** `T0008`.
- **Coordination risks:** Runs in parallel with `T0003`, `T0004`, and `T0007`; isolated inside `crates/fs-sync`.

## Acceptance

- [ ] `cargo test -p fs-sync` passes unidirectional Full Sync (`SYN-003`) and Snapshot Incremental Sync (`SYN-004`) preserving file data, directories, symlinks, hardlinks, xattrs, and `SyncAnchor` retention.
- [ ] Tests verify `Missing Blob Transfer` (`SYN-005`) skips already-present blobs and `FastCDC` / `RsyncRollingDelta` reconstruct modified multi-MiB files with reduced transferred bytes (`SYN-008`, `SYN-012`).
- [ ] Fault-injection tests interrupt sync mid-transfer, verify target `HEAD` remains untouched (`INV-015`), resume from `SyncCheckpointStore` without re-sending completed blobs (`SYN-006`), and verify divergent target `HEAD`/`BranchEpoch` aborts cleanly (`INV-015`).
- [ ] Rate-limit tests verify configured bandwidth and max-concurrency bounds are respected (`SYN-007`).

## Out of Scope

- `fs-server` HTTP sync endpoints & `HttpSyncTransport` (`T0008`) and bidirectional sync (`SYN-009`, P2).
