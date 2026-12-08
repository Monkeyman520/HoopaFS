# ADR-0016: Stage 5 Encryption, Cross-Device Sync, Three-Way Merge, and Desktop Mount Contracts

**Status:** Completed
**Date:** 2026-12-08

## Context

Stages 1–4 established the embedded kernel (`fs-core`, `fs-storage`), Linux FUSE and sandbox integration (`fs-platform`), `StandaloneDaemon` (`fs-server`), `.pfs` v1 portable images (`fs-image`), `PassthroughProvider`, `Hardlink` (`INV-007`), bounded POSIX extensions, and `IoThrottle` (`SEC-008`). Baseline v0.3 Phase 4 (`P1`) and the Stage 5 scope require closing cross-device mobility and end-to-end security across three new/extended subsystems (`fs-crypto`, `fs-sync`, `fs-platform`) plus daemon/CLI integration without violating `fs-core` dependency isolation ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)), data-first durability ([ADR-0003](./0003-three-state-model-txg-and-data-first-durability.md)), or honest capability probing (`INV-025`).

Key architectural choices needed resolution before slicing:
1. Whether Live Image `FullEncryption` (`SEC-013`, `INV-017`) covers only `DualRegionContainer` or both `DualRegionContainer` and `RedbSingleFileStore`, and how Keychain/KMS integration is bounded.
2. Whether `fs-sync` supports only in-process transport or also exposes `fs-server` HTTP chunked resumable endpoints and `ChangeFeed` SSE/MCP push subscriptions (`EVT-001` P1).
3. Whether three-way `Branch` merge (`VER-010`/`VER-011`, `INV-016`) is stateless or persists an interactive staged merge session for conflict resolution.
4. How Windows (`WinFsp` + Sandbox) and macOS (`macFUSE` / `NFSv3` + Seatbelt) native mounts are engineered and verified honestly in CI/dev environments lacking WinFsp kernel drivers or macOS hardware (`INV-025`).

## Decision

1. **Stage 5A — Dual-Engine Full Encryption, Portable Image AEAD, Keychain/KMS, and Audit (`crates/fs-crypto`, `fs-image`, `fs-storage`, `fs-core`):**
   - Keep `fs-core` free of cryptographic crate dependencies ([ADR-0001](./0001-core-architecture-and-module-boundaries.md)); define `EncryptionPolicy`, `CipherSuite`, `KeySlotMeta`, `KeyProvider`, `KmsProvider`, `AuditEvent`, and `AuditSink` traits in `fs-core`, and implement them in `crates/fs-crypto`.
   - Standardize on `XChaCha20-Poly1305` (default) and `AES-256-GCM` AEAD ciphers, `Argon2id` KDF, and a Master Key + `KeySlot` wrapping table supporting Passphrase, OS Keychain (Windows Credential Manager/DPAPI, macOS Keychain, Linux Secret Service — failing closed with `FsError::CapabilityUnsupported` when unavailable/headless per `INV-025`), and pluggable `KmsProvider` with a local/file envelope KMS implementation.
   - Deliver `PortableImage` encryption (`SEC-012`, `IMG-012`) first using `FEATURE_P1_ENCRYPTED` and `crypto_bootstrap_flags` ([ADR-0006](./0006-portable-image-blake3-merkle-and-lazy-mount.md), [ADR-0014](./0014-stage-3-portable-image-backup-and-cross-platform-contracts.md)): AEAD-encrypt manifest, metadata, `64 KiB` data blocks, and temporary staging files, while computing BLAKE3 Merkle hashes over ciphertext blocks so Lazy Mount preserves $O(\log N)$ tamper detection (`INV-026`, `INV-031`) and unencrypted Stage 3/4 `.pfs` v1 images remain backward-compatible.
   - Deliver `LiveImage` `FullEncryption` (`SEC-013`, `INV-017`) across **both** Live Image engines ([ADR-0009](./0009-freeze-pack-live-image-and-layout-thresholds.md)):
     - `DualRegionContainer`: envelope-encrypt both superblock-indexed metadata slots, append-only data records, and staging buffers, persisting a monotonic `(key_epoch, nonce_counter)` and bumping `key_epoch` on recovery so crashed/unflushed nonces can never be reused.
     - `RedbSingleFileStore`: wrap I/O in a page-level AEAD `redb::StorageBackend` using deterministic domain-separated `(key_epoch, page_id, write_seq)` nonces plus encrypted header/staging so table structure and metadata do not leak in plaintext.

2. **Stage 5B — Dual-Transport Unidirectional Sync, Delta Transfer, and Push Change Feed (`crates/fs-sync`, `fs-server`):**
   - Introduce `crates/fs-sync` implementing `Negotiate -> Plan -> Transfer -> Verify -> Stage -> Publish`, supporting unidirectional Full Sync (`SYN-003`), Snapshot Incremental Sync (`SYN-004`), Missing Blob Transfer (`SYN-005`), optional FastCDC (`SYN-012`) & rsync-like rolling-checksum delta (`SYN-008`), durable resumable checkpoints (`SYN-006`), rate/concurrency limits (`SYN-007`), `SyncAnchor` pinning, and atomic `(HEAD, BranchEpoch)` pre-publish validation (`INV-015`).
   - Abstract `SyncTransport` with both an in-process Pool-to-Pool transport (for SDK/CLI/fault injection) and `fs-server` HTTP chunked resumable endpoints + `HttpSyncTransport` client for cross-device / daemon-to-daemon transfers.
   - Upgrade `ChangeFeed` (`EVT-001` P1) with bounded in-process push subscriptions (path/event filters), `fs-server` HTTP SSE streams, and MCP notifications that explicitly deliver `ResyncRequired` on subscriber lag or `BranchEpoch` rollback (`INV-027`, [ADR-0004](./0004-rollback-epoch-revocation-and-gc-safety.md)).

3. **Stage 5B — Diff and Persisted Three-Way Merge (`crates/fs-sync`, `fs-core`, `fs-storage`):**
   - Implement Branch/Snapshot Diff (`VER-008`), DAG LCA resolution, and persisted interactive `StagedMergeSession` (`VER-010`) with pluggable `MergeDriver` (`VER-011`: built-in 3-way text merge, binary conflict, ours/theirs, and custom semantic driver hooks).
   - Unfinished or aborted merge sessions stay isolated in persisted staging metadata and never mutate the target `Branch` `HEAD` (`INV-016`); resolved sessions publish an atomic multi-parent `Commit`.

4. **Stage 5B — Desktop Native Mounts and OS Sandbox Linkage (`crates/fs-platform`, `SEC-015`):**
   - Generalize mounting behind a unified `MountAdapter` / `DesktopMountAdapter` seam alongside Linux `FuserMount` ([ADR-0011](./0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0013](./0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md)).
   - **Windows:** Dynamically load `winfsp-x64.dll` at runtime (compiling cleanly without WinFsp SDK installed; failing closed with `CapabilityUnsupported` per `INV-025` when absent, and supporting real Windows mount E2E when WinFsp is present) paired with Windows Sandbox (`Job Object` + `Restricted Token` / low-integrity containment with honest `SandboxCapabilities`).
   - **macOS:** Provide a pure-Rust **loopback `NFSv3` server** (cross-platform protocol-conformance-testable over TCP loopback without kernel extensions) alongside `#[cfg(target_os = "macos")]` `macFUSE` mount and `sandbox-exec` Seatbelt profile/launcher adapters.
   - Wire `AuditSink` across key management, sync, merge, desktop mounts, and sandbox enforcement (`SEC-016`).

## Consequences

- Closes all Phase 4 (`P1`) security, sync, merge, and desktop platform deliverables (`SEC-012`–`016`, `IMG-012`, `SYN-003`–`008`, `SYN-012`, `VER-008`, `VER-010`, `VER-011`, `EVT-001` P1) and activates `INV-015`, `INV-016`, and `INV-017` while preserving `fs-core` isolation and P0/Stage 4 invariants.
- Keeps bidirectional sync (`SYN-009`), multi-device automatic conflict resolution (`SYN-010`/`SYN-011`), S3/OpenDAL remote backends (`ST-009`/`ST-010`), `FUSE_PASSTHROUGH`, and vendor-specific cloud KMS SDKs out of Stage 5 scope.
- Enforces honest verification boundaries: Windows builds without WinFsp verify dynamic loading/fail-closed behavior (`INV-025`) and dispatcher logic (gating live OS mount tests on WinFsp availability); macOS `NFSv3` protocol behavior is verified cross-platform via loopback TCP while `macFUSE`/Seatbelt compile-time & policy tests run natively on macOS or cross-checkable unit layers.
