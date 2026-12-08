# Stage 5: Encryption, Cross-Device Sync, Merge, and Desktop Mounts (Phase 4 · P1)

**Sources:**
- Spec: [0006-stage-5-encryption-sync-merge-and-desktop-mounts.md](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md)
- ADR: [0016-stage-5-encryption-sync-merge-and-desktop-mounts.md](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)
- Context: [CONTEXT.md](../../CONTEXT.md)
- Governance: `CONSTITUTION.md` Articles 1–3, Baseline v0.3 (`INV-015`, `INV-016`, `INV-017`, `INV-025`, `INV-026`, `INV-027`, `INV-029`, `INV-031`)

## Overview

Stage 5 delivers Phase 4 (`P1`) across two parallel execution tracks after shared `fs-core` seams (`T0001`) settle:
- **Track 5A (Encryption & Security):** `fs-crypto` AEAD/`Argon2id`/`KeySlot`/`KeyProvider`/`KmsProvider`/`AuditSink` (`T0002`) → `.pfs` Portable Image encryption (`T0003`) & Live Image dual-engine full encryption (`T0004`).
- **Track 5B (Sync, Merge, Push Feed & Desktop Platform):** Diff & persisted 3-way `StagedMergeSession` (`T0005`) → unidirectional Full/Incremental/Delta Sync & Transports (`T0006`), in parallel with Windows `WinFsp` + Sandbox & macOS `NFSv3`/`macFUSE`/Seatbelt (`T0007`).
- Both tracks converge in `fs-server` / `fs-cli` integration (`T0008`) and the Stage 5 Exit Gate (`T0009`).

## Dependencies

| Blocker | Blocked | Reason — why consumer cannot proceed first |
| :--- | :--- | :--- |
| T0001 | T0002 | `fs-crypto` implements `fs-core` `KeyProvider`, `KmsProvider`, `AuditSink`, `EncryptionPolicy`, and `KeySlotMeta` traits/types |
| T0002 | T0003 | `.pfs` encryption (`fs-image`) requires `fs-crypto` AEAD, `Argon2id`, `KeySlot` table, and `AuditSink` emitters |
| T0002 | T0004 | Live Image full encryption (`fs-storage`) requires `fs-crypto` AEAD ciphers, epoch-scoped Nonce guard, `KeyProvider`, and `AuditSink` |
| T0001 | T0005 | `fs-sync` diff and `StagedMergeSession` consume `fs-core` merge session structs, `MetadataStore` multi-parent/merge seams, and `AuditSink` |
| T0005 | T0006 | `fs-sync` sync engine shares `crates/fs-sync` scaffolding, DAG traversal, and commit lineage utilities established in `T0005` |
| T0001 | T0007 | Desktop mounts and sandboxes (`fs-platform`) consume `fs-core` `MountAdapter` metadata, `AuditSink`, and `ContainmentLevel` / `CapabilityUnsupported` seams |
| T0003 | T0008 | `fs-server` and `fs-cli` encrypted `.pfs` unlock/export/key-slot commands depend on `T0003` |
| T0004 | T0008 | `fs-server` and `fs-cli` encrypted Live Image open/rotate/recovery flows depend on `T0004` |
| T0006 | T0008 | `fs-server` HTTP sync endpoints + `HttpSyncTransport` and `fs-cli` sync/merge commands depend on `T0006` |
| T0007 | T0008 | `fs-server` desktop mount manager and `fs-cli` mount/sandbox subcommands depend on `T0007` |
| T0008 | T0009 | Stage 5 Exit Gate runs E2E crash recovery, cross-device HTTP/local sync, 3-way merge, SSE/MCP push, and desktop platform gates across all integrated layers |

## Coordination

| Tickets | Risk | Strategy |
| :--- | :--- | :--- |
| T0002, T0005 | Both add new workspace crates (`crates/fs-crypto` and `crates/fs-sync`) to root `Cargo.toml` | `T0002` registers `fs-crypto`; `T0005` appends `fs-sync` cleanly without touching `fs-crypto` dependencies |
| T0004, T0005 | Both touch `crates/fs-storage` (`live_image/` vs `metadata/` merge-session persistence) | `T0004` owns `crates/fs-storage/src/live_image/{dual_region,redb_single}.rs` & crypto backend wrapper; `T0005` owns `MetadataStore` merge-session persistence in `crates/fs-storage/src/metadata/` |
| T0003, T0004 | Both consume `crates/fs-crypto` APIs concurrently | Freeze `fs-crypto` public cipher/slot/nonce API in `T0002` before starting `T0003` and `T0004` in parallel |
| T0006, T0007 | Fully disjoint crates (`fs-sync` vs `fs-platform`) | Execute in parallel after `T0001`/`T0005` |

## Recommended Order

1. **T0001** — Land shared `fs-core` Stage 5 traits/types (`EncryptionPolicy`, `KeyProvider`, `KmsProvider`, `AuditSink`, `StagedMergeSession` & `MetadataStore` merge seams, `ChangeFeedHub` push filter/lag seams, `MountAdapter` metadata) with zero reverse dependencies.
2. **Parallel Wave 1 (`T0002` || `T0005` || `T0007`):**
   - **5A (`T0002`)**: Build `crates/fs-crypto` (AEAD, `Argon2id`, `KeySlot`, OS Keychain, envelope `KmsProvider`, tamper-evident `AuditSink`).
   - **5B-Merge (`T0005`)**: Initialize `crates/fs-sync` + `fs-storage` merge persistence for Branch/Snapshot Diff, DAG LCA, persisted `StagedMergeSession`, and `MergeDriver`s.
   - **5B-Platform (`T0007`)**: Build Windows dynamic `winfsp-x64.dll` + Job/RestrictedToken Sandbox, loopback `NFSv3` server, and macOS `macFUSE`/Seatbelt adapters in `crates/fs-platform`.
3. **Parallel Wave 2 (`T0003` || `T0004` || `T0006`):**
   - **5A-Image (`T0003`)**: Deliver `.pfs` `FullEncryption` + ciphertext BLAKE3 Merkle verification (`SEC-012`, `IMG-012`, `INV-031`).
   - **5A-Live (`T0004`)**: Deliver `DualRegionContainer` and `RedbSingleFileStore` `FullEncryption` + crash recovery & Nonce uniqueness (`SEC-013`, `INV-017`).
   - **5B-Sync (`T0006`)**: Deliver unidirectional Full/Incremental/Delta Sync (`FastCDC` + rolling checksum), resumable checkpoints, rate limits, and Local/fault-injection `SyncTransport` (`INV-015`).
4. **T0008** — Integrate `fs-server` (HTTP resumable sync + `HttpSyncTransport`, HTTP SSE & MCP push `ChangeFeed`, key-slot/audit/merge/desktop-mount endpoints) and `fs-cli`.
5. **T0009** — Execute the Stage 5 Exit Gate (`INV-015`, `INV-016`, `INV-017`, `INV-027`, `INV-031`, desktop mount & sandbox gates, and WSL2 Linux non-regression).

## Ticket Index

| Ticket | Status | Track | File | Outcome |
| :--- | :--- | :--- | :--- | :--- |
| T0001 | Done | Shared | [T0001-core-crypto-audit-sync-merge-and-change-feed-seams.md](./T0001-core-crypto-audit-sync-merge-and-change-feed-seams.md) | `fs-core` traits/types for encryption, keys, audit, merge sessions, push `ChangeFeed`, and desktop mounts |
| T0002 | Done | 5A | [T0002-fs-crypto-aead-argon2id-keyslots-keychain-and-kms.md](./T0002-fs-crypto-aead-argon2id-keyslots-keychain-and-kms.md) | `crates/fs-crypto` AEAD, `Argon2id`, `KeySlot`s, OS Keychain, envelope `KmsProvider`, and `AuditSink` |
| T0003 | Done | 5A | [T0003-portable-image-full-encryption-and-merkle-verification.md](./T0003-portable-image-full-encryption-and-merkle-verification.md) | `.pfs` `FullEncryption` (`FEATURE_P1_ENCRYPTED`) and $O(\log N)$ ciphertext Merkle Lazy Mount (`INV-031`) |
| T0004 | Done | 5A | [T0004-live-image-full-encryption-crash-recovery-and-nonce-uniqueness.md](./T0004-live-image-full-encryption-crash-recovery-and-nonce-uniqueness.md) | Dual-engine Live Image `FullEncryption` (`DualRegionContainer` & `RedbSingleFileStore`), crash recovery & Nonce guard (`INV-017`) |
| T0005 | Done | 5B | [T0005-branch-diff-staged-three-way-merge-and-merge-drivers.md](./T0005-branch-diff-staged-three-way-merge-and-merge-drivers.md) | Branch/Snapshot Diff (`VER-008`), persisted `StagedMergeSession` (`VER-010`), and pluggable `MergeDriver` (`VER-011`, `INV-016`) |
| T0006 | Done | 5B | [T0006-unidirectional-sync-delta-resume-throttle-and-transports.md](./T0006-unidirectional-sync-delta-resume-throttle-and-transports.md) | Unidirectional Full/Incremental/FastCDC/rsync Sync, resumable checkpoints, rate limits, and `SyncTransport` (`INV-015`) |
| T0007 | Done | 5B | [T0007-desktop-mounts-winfsp-nfsv3-macfuse-and-sandbox-linkage.md](./T0007-desktop-mounts-winfsp-nfsv3-macfuse-and-sandbox-linkage.md) | Windows dynamic `WinFsp` + Job/RestrictedToken Sandbox, loopback `NFSv3`, and macOS `macFUSE`/Seatbelt (`SEC-015`) |
| T0008 | Done | Converge | [T0008-daemon-http-sync-sse-mcp-and-cli-stage5-integration.md](./T0008-daemon-http-sync-sse-mcp-and-cli-stage5-integration.md) | `fs-server` HTTP sync, SSE/MCP push `ChangeFeed`, audit/merge/crypto/mount endpoints, and `fs-cli` commands |
| T0009 | Done | Exit Gate | [T0009-stage-5-exit-gate-inv015-016-017-crash-sync-merge-and-platform.md](./T0009-stage-5-exit-gate-inv015-016-017-crash-sync-merge-and-platform.md) | Stage 5 Exit Gate verifying `INV-015`/`016`/`017`, crash recovery, sync, merge, push feed, and desktop mounts |
