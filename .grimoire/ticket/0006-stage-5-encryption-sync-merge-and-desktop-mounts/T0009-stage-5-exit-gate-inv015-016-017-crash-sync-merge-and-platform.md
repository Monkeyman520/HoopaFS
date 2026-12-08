# T0009: Stage 5 Exit Gate — `INV-015` / `016` / `017`, Crash Recovery, Cross-Device Sync, Merge, and Desktop Platforms

**Status:** Done
**Track:** Exit Gate
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md), `CONSTITUTION.md`, Baseline v0.3 §16.1

## Outcome

An automated Stage 5 Exit Gate suite in `tests/` verifies every Stage 5 requirement and invariant (`INV-015`, `INV-016`, `INV-017`, `INV-025`, `INV-027`, `INV-029`, `INV-031`) across encryption crash recovery, cross-device sync, 3-way merge conflict resolution, push change feeds, and desktop mounts/sandboxes without regressing Stage 1–4 suites.

## Scope & Files

- `tests/Cargo.toml` & `tests/stage5_exit_gate/` (plus `tests/stage5_exit_gate.rs`) — add `fs-crypto`, `fs-sync`, and Stage 5 adversarial E2E suites covering:
  1. **Encryption & Crash Recovery (`INV-017`, `INV-031`):**
     - `.pfs` `FullEncryption` export -> key-slot rotation -> `Lazy Mount` $O(\log N)$ ciphertext Merkle 1-byte tamper detection -> wrong-key rejection -> backward-compat Stage 3/4 `.pfs` check;
     - `DualRegionContainer` and `RedbSingleFileStore` `FullEncryption` torn-write/reorder crash injection, Nonce-uniqueness audit across multiple recovery cycles, zero plaintext on-disk leak scan, `FileEnvelopeKmsProvider` & `OsKeychainProvider` (`INV-025`), and `JsonlAuditSink` chain tamper detection.
  2. **Cross-Device Sync (`INV-015`):**
     - Unidirectional Full Sync (`SYN-003`), Snapshot Incremental Sync (`SYN-004`), Missing Blob Transfer (`SYN-005`), FastCDC (`SYN-012`) & rsync rolling-checksum delta (`SYN-008`) over both `LocalPoolSyncTransport` and `fs-server` `HttpSyncTransport`;
     - Mid-transfer disconnect/kill + `SyncCheckpoint` resume (`SYN-006`), bandwidth/concurrency enforcement (`SYN-007`), and target `(HEAD, BranchEpoch)` divergence abort leaving target untouched (`INV-015`).
  3. **Diff, 3-Way Merge & Push Feed (`INV-016`, `INV-027`):**
     - `Branch`/`Snapshot` Diff (`VER-008`), DAG LCA + persisted `StagedMergeSession` conflict matrix (text auto-merge, overlapping/binary/delete-modify/add-add conflicts, custom `MergeDriver`), pool reopen mid-merge, `abort_merge`, and `commit_merge` (`INV-016`);
     - HTTP SSE & MCP `ChangeFeed` push subscriptions with path filters, lag overflow `ResyncRequired`, and `BranchEpoch` rollback `ResyncRequired` (`INV-027`, `INV-029`).
  4. **Desktop Mounts & Sandbox (`SEC-015`, `INV-025`):**
     - Windows `Job Object` + `Restricted Token` containment E2E and dynamic `winfsp-x64.dll` probe (`CapabilityUnsupported` when absent + `#[ignore]`/conditional live WinFsp mount E2E when driver present);
     - Cross-platform pure-Rust loopback `NFSv3` TCP protocol E2E against a HoopaFS workspace;
     - macOS `sandbox-exec` Seatbelt profile & `macFUSE` unit/compile verification + WSL2 `archlinux` `cargo test` confirming Linux FUSE & `LinuxSandbox` pass cleanly.

## Approach

- Reuse `FaultInjectionBackendWrapper` from `fs-storage` and `FaultInjectingSyncTransport` from `fs-sync` for deterministic reproducible crash/disconnect testing.
- Run full `cargo test --workspace` on both the Windows host and WSL2 `archlinux` Linux so cross-platform regression coverage matches Stage 4 standards.

## Dependencies and Coordination

- **Blocked by:** `T0008`.
- **Blocks:** none.
- **Coordination risks:** Read-only across prior stage crates; verifies all Stage 1–5 suites together.

## Acceptance

- [ ] `cargo test --workspace` passes on Windows host including all `tests/stage5_exit_gate` encryption crash-recovery (`INV-017`), sync resume/divergence (`INV-015`), 3-way merge (`INV-016`), push feed (`INV-027`), loopback `NFSv3`, Windows Sandbox, and WinFsp probe/dispatch tests (and live WinFsp test if driver is installed).
- [ ] `cargo test --workspace` passes on WSL2 `archlinux` Linux with Linux FUSE, `LinuxSandbox`, `PassthroughProvider`, and Stage 5 suites green.
- [ ] Zero regressions in `tests/stage1_exit_gate`, `stage2_exit_gate`, `stage3_exit_gate`, `stage4_exit_gate`, `tests/conformance`, and `tests/recovery`.

## Out of Scope

- Phase 5 S3/OpenDAL remote backends, segment compression, `FUSE_PASSTHROUGH`, and Phase 6 distributed consensus/bidirectional sync.
