# Stage 5: Encryption, Cross-Device Sync, Merge, and Desktop Mounts (Phase 4 · P1)

**Spec ID:** 0006
**Status:** Implemented
**Date:** 2026-12-08
**Sources:** `CONSTITUTION.md` Articles 1–3; Architecture Baseline v0.3 (§10, §11, §13, §14, §16 `INV-015`/`016`/`017`/`025`/`026`/`027`/`029`/`031`, §17 Phase 4, §19); [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md); [ADR-0003](../adr/0003-three-state-model-txg-and-data-first-durability.md); [ADR-0004](../adr/0004-rollback-epoch-revocation-and-gc-safety.md); [ADR-0006](../adr/0006-portable-image-blake3-merkle-and-lazy-mount.md); [ADR-0009](../adr/0009-freeze-pack-live-image-and-layout-thresholds.md); [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md); [ADR-0012](../adr/0012-stage-1-embedded-kernel-boundaries-and-storage-contract.md); [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md); [ADR-0014](../adr/0014-stage-3-portable-image-backup-and-cross-platform-contracts.md); [ADR-0015](../adr/0015-stage-4-passthrough-posix-extensions-and-io-throttling.md); [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md); Stage 5 user clarification decisions.

---

## Requirements

Stage 5 delivers Phase 4 (`P1`) end-to-end encryption, key management, auditing, cross-device synchronization, three-way branch merging, advanced push change feeds, and Windows/macOS native mounts with OS sandbox linkage across two parallel tracks (**5A Security & Encryption** and **5B Sync, Merge & Desktop Platform**):

### Track 5A — Encryption, Key Management, and Audit (`fs-crypto`, `fs-image`, `fs-storage`, `fs-core`)
1. **Cryptographic Core & Key Slots (`crates/fs-crypto`):**
   - Support AEAD encryption with `XChaCha20-Poly1305` (default) and `AES-256-GCM`, `Argon2id` password-based KDF, and Master Key wrapping via a versioned `KeySlot` table enabling key addition, rotation, and revocation without bulk re-encryption.
   - Guarantee secret key material zeroization on drop and monotonic epoch-scoped Nonce generation preventing `(key, nonce)` reuse across operations and process restarts.
2. **Portable Image Full Encryption (`SEC-012`, `IMG-012`):**
   - Activate `FEATURE_P1_ENCRYPTED` and `crypto_bootstrap_flags` in `.pfs` (`crates/fs-image`) while preserving full backward compatibility for reading/mounting unencrypted Stage 3/4 `.pfs` v1 images.
   - Under `FullEncryption`, AEAD-encrypt the manifest, logical metadata, `64 KiB` data blocks, and temporary staging files; compute BLAKE3 Merkle hashes over ciphertext blocks so `Lazy Mount` continues to deliver $O(\log N)$ on-demand tamper detection (`INV-026`, `INV-031`) prior to decryption.
   - Wrong credentials, corrupted key slots, or tampered ciphertext/Merkle nodes MUST fail closed (`CorruptionDetected` / `PermissionDenied`).
3. **Live Image Full Encryption & Crash Recovery (`SEC-013`, `INV-017`):**
   - Support `FullEncryption` across **both** Live Image engines in `crates/fs-storage`:
     - `DualRegionContainer`: encrypt both Region A dual metadata slots, Region B append-only blob records, and temporary staging buffers; persist monotonic `(key_epoch, nonce_counter)` in superblocks and atomically bump `key_epoch` on recovery so crashed/unflushed writes can never collide with post-recovery Nonces.
     - `RedbSingleFileStore`: wrap storage I/O in a page-level AEAD `redb::StorageBackend` deriving unique domain-separated `(key_epoch, page_id, write_seq)` Nonces and encrypting headers/staging so table structure and sensitive metadata never appear in plaintext on disk.
   - Validate `FilesystemProfile::SecureWorkspace` against encryption capability and fail closed (`CapabilityUnsupported`, `INV-025`) if an unencrypted/volatile backend is paired with a mandatory encryption policy.
   - Pass fault-injection crash recovery (`kill`, partial write, write reordering) with zero violation of declared durability guarantees (`INV-017`) and zero Nonce reuse.
4. **OS Keychain & Pluggable KMS (`SEC-014`):**
   - Define `KeyProvider` and `KmsProvider` traits in `fs-core` and implement:
     - Passphrase (`Argon2id` Key Slot) provider;
     - OS Keychain adapters (Windows Credential Manager / DPAPI, macOS Keychain, Linux Secret Service/keyring), returning explicit `FsError::CapabilityUnsupported` (`INV-025`) when headless or unavailable;
     - Pluggable `KmsProvider` trait with a shipped local/file envelope KMS implementation.
5. **Security & Lifecycle Audit Interface (`SEC-016`):**
   - Define `AuditEvent` and `AuditSink` in `fs-core` with a tamper-evident append-only JSONL + bounded ring-buffer sink in `fs-crypto`, recording key unlock/rotation/failures, AEAD/Merkle tamper errors, sync negotiation/publish, merge commits/aborts, mount/unmount, and sandbox enforcement across `fs-crypto`, `fs-sync`, `fs-platform`, and `fs-server`.

### Track 5B — Sync, Merge, Push Change Feed, and Desktop Platforms (`fs-sync`, `fs-platform`, `fs-server`, `fs-cli`)
6. **Unidirectional Sync & Delta Transfer (`SYN-003`–`SYN-008`, `SYN-012`, `INV-015`):**
   - Implement `crates/fs-sync` around the six-phase pipeline `Negotiate -> Plan -> Transfer -> Verify -> Stage -> Publish`.
   - Deliver unidirectional Full Sync (`SYN-003`), Snapshot-based Incremental Sync (`SYN-004`), Missing Blob Transfer (`SYN-005`), optional FastCDC (`SYN-012`) and rsync-like rolling-checksum file delta (`SYN-008`), durable resumable transfer checkpoints (`SYN-006`), and configurable byte-bandwidth / concurrent-stream rate limits (`SYN-007`).
   - Support both an in-process Pool-to-Pool `SyncTransport` (for embedded SDK, CLI, and deterministic fault injection) and `fs-server` HTTP chunked resumable endpoints + `HttpSyncTransport` client for cross-device / multi-daemon sync.
   - Pin synchronization baselines via `SyncAnchor` (`SYN-002`) and enforce pre-publish `(HEAD, BranchEpoch)` verification so failed, interrupted, or divergent syncs NEVER mutate or corrupt the target's published `HEAD` (`INV-015`).
7. **Branch/Snapshot Diff & Persisted Three-Way Merge (`VER-008`, `VER-010`, `VER-011`, `INV-016`):**
   - Provide structured `Branch` / `Snapshot` / `Commit` Diff (`VER-008`) comparing paths, types, metadata, permissions/xattrs, symlinks, hardlinks, and content revisions.
   - Implement DAG lowest common ancestor (LCA) lookup and persisted interactive `StagedMergeSession` (`VER-010`) with pluggable `MergeDriver` (`VER-011`: built-in 3-way line text merge, binary conflict detector, `ours`/`theirs` strategy, and custom semantic driver trait).
   - Unresolved conflicts keep the session staged with explicit conflict metadata without altering target `HEAD` (`INV-016`); once all conflicts are resolved, publish an atomic multi-parent `Commit` (or cleanly discard via `abort_merge`).
8. **Advanced Change Feed Subscriptions (`EVT-001` P1, `INV-027`):**
   - Extend P0 `watch_commits` pull queries (`fs-core` + `fs-server`) with bounded push subscriptions supporting path-prefix and event-kind filters, delivered in-process and over `fs-server` HTTP SSE streams and MCP subscription notifications.
   - Emit explicit `ResyncRequired` notifications whenever a subscriber lags past the bounded ring window or when `BranchEpoch` increments on `Rollback` (`INV-027`, `INV-029`).
9. **Desktop Native Mounts & Sandbox Linkage (`SEC-015`):**
   - Extend `crates/fs-platform` with a unified `MountAdapter` / `DesktopMountAdapter` surface:
     - **Windows:** Dynamic runtime loader for `winfsp-x64.dll` translating WinFsp filesystem callbacks onto `FilesystemProvider` / `HandleFastPath` (compiling cleanly without WinFsp SDK installed; failing closed with `FsError::CapabilityUnsupported` per `INV-025` when driver is absent; supporting real mounted filesystem I/O when WinFsp is present) + Windows `SandboxLauncher` using Win32 `Job Object` + `Restricted Token` / low-integrity containment with honest `SandboxCapabilities`.
     - **macOS:** Pure-Rust loopback `NFSv3` TCP server (protocol-conformance-testable across Windows/Linux/macOS without kernel extensions) + `#[cfg(target_os = "macos")]` `macFUSE` mount adapter + `sandbox-exec` Seatbelt profile generator and launcher (`#[cfg(target_os = "macos")]` with cross-platform policy generation tests).
   - Wire Stage 5 operations across `fs-server` (HTTP/MCP) and `fs-cli` while preserving WSL2 `archlinux` Linux FUSE and `LinuxSandbox` behavior with zero regressions.

---

## Solution

- Keep `fs-core` strictly free of cryptographic, transport, OS FUSE/WinFsp, and `Tokio` runtime dependencies ([ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md)) by adding only pure trait/type contracts (`EncryptionPolicy`, `KeyProvider`, `KmsProvider`, `AuditSink`, `MergeSession` metadata seams, `ChangeFeedHub`, `MountAdapter` metadata).
- Place all cryptography, KDF, Key Slots, OS Keychain/KMS wrappers, and tamper-evident `AuditSink` implementations in `crates/fs-crypto`, consumed by `fs-image` (`.pfs` encryption), `fs-storage` (Live Image dual-engine encryption), `fs-sync`, `fs-platform`, `fs-server`, and `fs-cli`.
- Place Diff, DAG LCA, `StagedMergeSession`, `MergeDriver`s, FastCDC/rsync delta codecs, checkpointed `SyncEngine`, and `SyncTransport` in `crates/fs-sync`, consuming `fs-core` and `fs-storage`/`fs-crypto` traits.
- Extend `crates/fs-platform` with Windows dynamic WinFsp + Job/RestrictedToken Sandbox, pure-Rust loopback `NFSv3`, and macOS `macFUSE`/Seatbelt behind unified `MountAdapter` and `SandboxLauncher` seams.

### Seams

| Seam | Connects | Expects | Provides |
| :--- | :--- | :--- | :--- |
| `KeyProvider` / `KmsProvider` | `fs-core` / consumers → `fs-crypto` | `KeySlotMeta`, credential/passphrase or KMS key ID, `EncryptionPolicy` | Unwrapped Master Key (`Zeroizing`), rotated/added `KeySlotMeta`, or honest `CapabilityUnsupported` (`INV-025`) |
| `AuditSink` | `fs-crypto` / `fs-sync` / `fs-platform` / `fs-server` → `AuditSink` impl | Structured `AuditEvent` (timestamp, actor, workspace/pool, action, outcome, detail) | Tamper-evident BLAKE3-chained JSONL persistence + bounded queryable event ring (`SEC-016`) |
| `LiveCryptoEngine` / `EncryptedStorageBackend` | `fs-storage` (`DualRegionContainer`, `RedbSingleFileStore`) → `fs-crypto` | Master Key, `(key_epoch, page_id / record_seq, write_seq)`, plaintext page/record + AAD | Authenticated ciphertext + monotonic epoch advancement on recovery guaranteeing zero Nonce reuse (`INV-017`) |
| `PfsCryptoCodec` | `fs-image` (`.pfs` export/mount/restore) → `fs-crypto` | `EncryptionPolicy`, `KeyProvider`, `64 KiB` blocks, `crypto_bootstrap_flags` | Encrypted manifest/metadata/blocks/staging + ciphertext BLAKE3 Merkle tree preserving $O(\log N)$ verification (`INV-031`) |
| `SyncTransport` | `fs-sync` `SyncEngine` → Local Pool or `fs-server` HTTP | Volume/Branch/Snapshot IDs, `SyncAnchor`, missing `BlobId`s or FastCDC/rsync delta chunks, `SyncCheckpoint` | Verified staged objects, pre-publish `(HEAD, BranchEpoch)` check, atomic `SyncAnchor` advance (`INV-015`) |
| `StagedMergeSession` / `MergeDriver` | `fs-sync` → `MetadataStore` & `BlobStore` / custom drivers | Target `Branch`, source `Commit`, base LCA, path conflict payload | Persisted conflict/resolution state, driver-merged bytes, or atomic multi-parent `Commit` (`INV-016`) |
| `ChangeFeedHub` | `VersionEngine` / `fs-core` → `fs-server` (SSE/MCP) & SDK subscribers | `BranchId`, `from_seq`, `ChangeFeedFilter` (path prefix, event kinds) | Ordered `ChangeFeedEntry` push stream or explicit `ResyncRequired` on lag / `BranchEpoch` rollback (`INV-027`, `INV-029`) |
| `DesktopMountAdapter` & `SandboxLauncher` | `fs-platform` (`WinFsp`, `NFSv3`, `macFUSE`, `WinSandbox`, `Seatbelt`) → `FilesystemProvider` / `fs-server` | `Workspace`, `MountConfig`, `SandboxPolicy`, `AuditSink` | Honest `CapabilityUnsupported` when OS driver absent (`INV-025`), native/loopback mount dispatch, OS process confinement (`SEC-015`) |

---

## End-to-End Tests

### 1. Encrypted Portable Image Export, Key Slot Rotation, and Merkle Tamper Detection (`SEC-012`, `IMG-012`, `INV-031`)
- **Given:** A `Workspace` containing multi-repo files, symlinks, and xattrs, exported to an encrypted `work.pfs` (`XChaCha20-Poly1305` + `Argon2id` passphrase Key Slot + secondary `KmsProvider` Key Slot).
- **When:** The user rotates/revokes the first passphrase slot, unlocks via the second slot, mounts `work.pfs` with `Lazy Mount`, reads random offsets, and then flips 1 byte in a ciphertext data block and 1 byte in a Key Slot on a copy.
- **Then:** Authorized reads return identical content; the corrupted Key Slot rejects unlock cleanly (`PermissionDenied`/`CorruptionDetected`); the 1-byte data tamper is detected in $O(\log N)$ at the exact `64 KiB` Merkle block read (`INV-031`) without reading unrelated blocks; unencrypted Stage 3/4 `.pfs` images remain mountable.

### 2. Encrypted Live Image Crash Recovery and Nonce Uniqueness (`SEC-013`, `INV-017`)
- **Given:** Encrypted `DualRegionContainer` and encrypted `RedbSingleFileStore` `work.img` pools initialized under `FilesystemProfile::SecureWorkspace`.
- **When:** A fault-injection harness injects torn writes, write reordering, and abrupt crashes mid-transaction and mid-compaction, followed by reopen, recovery, and resumed writes, while scanning on-disk files for plaintext filename/content substrings and recording every `(key_epoch, nonce)` emitted across cycles.
- **Then:** All acknowledged durable commits survive intact (`INV-017`); uncommitted writes leave zero partial logical state (`INV-004`); disk bytes contain zero plaintext filename/content leaks; zero `(key, nonce)` pairs repeat across pre-crash and post-recovery epochs.

### 3. Keychain / Envelope KMS and Tamper-Evident Audit Chain (`SEC-014`, `SEC-016`, `INV-025`)
- **Given:** An encrypted `StoragePool` configured with an `AuditSink` (JSONL + hash chain) and tested across Passphrase, local file-envelope `KmsProvider`, and OS Keychain (`CapabilityUnsupported` when simulated headless).
- **When:** Callers perform unlock, failed wrong-password unlock, key rotation, sync publish, merge abort, and mount/unmount operations, and a test tampers with one intermediate JSONL line.
- **Then:** Headless Keychain calls fail closed with `CapabilityUnsupported` (`INV-025`); valid `KmsProvider`/Passphrase unlocks succeed; `AuditSink::verify_chain()` passes on intact logs and flags the tampered line.

### 4. Cross-Device Unidirectional Sync, Delta Transfer, Resume, and Divergence Safety (`SYN-003`–`SYN-008`, `SYN-012`, `INV-015`)
- **Given:** Source and destination `StoragePool`s (tested over both in-process `SyncTransport` and `fs-server` HTTP endpoints) sharing an initial `SyncAnchor`, with large modified files (testing both FastCDC and rsync-like rolling-checksum delta modes) and bandwidth/concurrency limits.
- **When:** A snapshot incremental sync is interrupted mid-transfer, resumed from its persisted `SyncCheckpoint`, and separately a second sync attempts to publish onto a target `Branch` whose `HEAD` or `BranchEpoch` diverged concurrently.
- **Then:** Resumed sync transfers only remaining chunks/missing blobs, verifies hashes before publishing, advances `SyncAnchor` atomically, and respects bandwidth bounds; the divergent/aborted sync leaves the target `HEAD` and readable tree completely untouched (`INV-015`).

### 5. Branch Diff and Persisted 3-Way Staged Merge with Pluggable Driver (`VER-008`, `VER-010`, `VER-011`, `INV-016`)
- **Given:** Two branches diverged from a common ancestor `Commit`: non-overlapping edits, overlapping line edits mergeable by 3-way text `MergeDriver`, a binary/overlapping conflict requiring interactive resolution, and a custom semantic `MergeDriver`.
- **When:** The caller inspects `Branch` Diff, starts `begin_merge` creating a persisted `StagedMergeSession`, closes and reopens the store before resolving conflicts, tests `abort_merge` on one copy, and resolves remaining conflicts + `commit_merge` on another.
- **Then:** Before `commit_merge` or after `abort_merge`, the target `Branch` `HEAD` and files remain completely unchanged (`INV-016`); after resolving via built-in and custom `MergeDriver`s and committing, the target advances to an atomic multi-parent `Commit` containing merged state.

### 6. Advanced Push Change Feed Over HTTP SSE and MCP (`EVT-001` P1, `INV-027`, `INV-029`)
- **Given:** Active subscribers on `ChangeFeedHub` (in-process stream, HTTP `SSE`, and `MCP` notifications) filtered to `/src/` path prefixes.
- **When:** Commits touch `/src/lib.rs` and `/docs/notes.md`, then a burst overflows a bounded slow subscriber buffer, and finally `Branch::rollback` increments `BranchEpoch`.
- **Then:** Subscribers receive filtered notifications only for `/src/lib.rs`; the overflowed subscriber and post-rollback subscriber both receive explicit `ResyncRequired` notices (`INV-027`, `INV-029`).

### 7. Desktop Native Mounts and OS Sandbox Linkage (`SEC-015`, `INV-025`)
- **Given:** `DesktopMountAdapter` and `SandboxLauncher` in `crates/fs-platform`.
- **When:**
  - On Windows: probe `winfsp-x64.dll` (verifying `CapabilityUnsupported` when absent per `INV-025`, and running mount/read/write/rename dispatch tests + gated live E2E when WinFsp is present) and launch a confined child process via Windows `Job Object` + `Restricted Token` blocking unauthorized host paths.
  - Cross-platform (Windows/Linux/macOS): start the pure-Rust loopback `NFSv3` TCP server over a HoopaFS `Workspace` and execute `LOOKUP`/`GETATTR`/`READDIR`/`READ`/`WRITE`/`CREATE`/`RENAME`/`REMOVE` protocol roundtrips.
  - Compile/policy-check `macFUSE` and `sandbox-exec` Seatbelt profile generation, and run WSL2 `archlinux` Linux FUSE/Sandbox non-regression tests.
- **Then:** All available platform mechanisms succeed and enforce containment/visibility (`INV-011`–`INV-013`), unavailable kernel drivers report `CapabilityUnsupported` honestly (`INV-025`), and Linux FUSE/Sandbox remains green.

---

## Decisions

- **Choice:** Deliver `FullEncryption` (`SEC-013`, `INV-017`) across **both** `DualRegionContainer` and `RedbSingleFileStore` (`redb::StorageBackend` page-level AEAD), using `XChaCha20-Poly1305` (default) / `AES-256-GCM`, `Argon2id` Key Slots, OS Keychain adapters (`INV-025` honest fallback), and a pluggable `KmsProvider` trait with a local/file envelope backend.
  - **Reason/source:** Settled Stage 5 clarification decision; [ADR-0001](../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0009](../adr/0009-freeze-pack-live-image-and-layout-thresholds.md), [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md).
- **Choice:** Abstract `SyncTransport` with both in-process Pool-to-Pool transport and `fs-server` HTTP chunked resumable endpoints (`HttpSyncTransport`), plus bounded push `ChangeFeed` subscriptions over HTTP SSE and MCP (`EVT-001` P1).
  - **Reason/source:** Settled Stage 5 clarification decision; [ADR-0013](../adr/0013-stage-2-isolation-overlay-sandbox-and-daemon-contracts.md), [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md).
- **Choice:** Persist interactive `StagedMergeSession` state (`VER-010`) with pluggable `MergeDriver` (`VER-011`) rather than stateless one-shot merge, isolating unresolved/aborted merges from target `HEAD` (`INV-016`).
  - **Reason/source:** Settled Stage 5 clarification decision; [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md), `CONSTITUTION.md` Article 2.3.
- **Choice:** Use dynamic `winfsp-x64.dll` loading + Windows Job/RestrictedToken Sandbox, pure-Rust loopback `NFSv3` server + `macFUSE`/Seatbelt adapters, gating live WinFsp/macFUSE kernel mount tests honestly on host driver/OS presence (`INV-025`).
  - **Reason/source:** Settled Stage 5 clarification decision; [ADR-0011](../adr/0011-freeze-linux-fuse-adapter-and-coherence.md), [ADR-0016](../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md), `CONSTITUTION.md` Article 3.1.
- **Choice (Explicit Low-Risk Assumptions):**
  - Default `Argon2id` cost parameters: `m = 64 MiB`, `t = 3`, `p = 4` (with an explicit fast configuration parameter permitted in unit tests).
  - Default FastCDC parameters (`SYN-012`): `min = 16 KiB`, `avg = 64 KiB`, `max = 256 KiB`; rsync-like rolling-checksum block size `4 KiB`–`64 KiB` with bounded delta frame payloads.
  - Default `AuditSink` storage format: append-only JSONL with monotonic sequence IDs and BLAKE3 previous-entry chaining, paired with a bounded in-memory query ring.
  - Default encrypted `.pfs` and Live Image streaming block unit: `64 KiB` aligned with `PFS_BLOCK_SIZE`.

---

## Test Plan

- **Stage 5A Crypto & Crash Recovery (`tests/stage5_exit_gate/` + `crates/fs-crypto` + `crates/fs-image` + `crates/fs-storage`):** Property tests and fault-injection matrices verifying `XChaCha20-Poly1305` / `AES-256-GCM`, `Argon2id` Key Slots, `.pfs` ciphertext BLAKE3 Merkle $O(\log N)$ tamper detection (`INV-031`), backward compatibility with Stage 3/4 unencrypted `.pfs`, `DualRegionContainer` and `RedbSingleFileStore` torn-write/reorder crash recovery, Nonce uniqueness across restarts (`INV-017`), zero plaintext leak scan, and `AuditSink` chain tamper verification.
- **Stage 5B Sync, Merge & Change Feed (`tests/stage5_exit_gate/` + `crates/fs-sync` + `crates/fs-server`):** Multi-daemon/local sync tests exercising Full & Incremental Sync, Missing Blob, FastCDC & rsync-like deltas, mid-stream abort/resume checkpoints, bandwidth/concurrency caps, `(HEAD, BranchEpoch)` divergence guard (`INV-015`), 3-way merge conflict persistence & custom `MergeDriver` (`INV-016`), and HTTP SSE / MCP `ChangeFeed` push lag + `ESTALE` rollback `ResyncRequired` (`INV-027`).
- **Desktop Mounts & Sandbox (`crates/fs-platform` + WSL2 `archlinux` + Windows host):** Windows `Job Object` / `Restricted Token` confinement tests, dynamic `winfsp-x64.dll` capability probe (`INV-025`) & dispatcher unit tests (+ gated live mount test when WinFsp is installed), cross-platform loopback TCP `NFSv3` protocol E2E suite, macOS `macFUSE`/`sandbox-exec` policy & compile checks, and WSL2 `archlinux` Linux FUSE / `LinuxSandbox` regression run.

---

## Out of Scope

- Bidirectional sync (`SYN-009`), automatic cross-device conflict resolution (`SYN-010`), and background auto-sync policies (`SYN-011`, P2).
- S3 / OpenDAL remote blob backends (`ST-009`, `ST-010`), ZIP/TAR archive sources (`ST-008`), data segment compression (`IMG-011`), and `FUSE_PASSTHROUGH` kernel bypass (Phase 5).
- Cloud vendor-specific KMS SDKs (AWS KMS, GCP KMS, Azure Key Vault) — covered only via the pluggable `KmsProvider` trait and local/file envelope implementation.
- Distributed metadata consensus, leases, and fencing (`Phase 6`).

---

## Future Evolution

- Plugging cloud HTTP/gRPC KMS backends (e.g., HashiCorp Vault Transit, AWS KMS) into `KmsProvider` without touching `fs-core` or storage engines.
- Extending `SyncTransport` + `StagedMergeSession` to bidirectional sync (`SYN-009` / `SYN-010`) and remote S3/OpenDAL object backends in Phase 5–6.
- Enabling native macOS `macFUSE` and Windows `WinFsp` live OS driver gates in dedicated CI runners.
