# T0001: Shared `fs-core` Seams for Encryption, Audit, Sync/Merge, Push Change Feed, and Desktop Mounts

**Status:** Done
**Track:** Shared Foundation
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0001](../../adr/0001-core-architecture-and-module-boundaries.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

`fs-core` exposes cohesive, runtime-agnostic trait and type contracts enabling parallel Stage 5A (`fs-crypto`, `fs-image`, `fs-storage`) and Stage 5B (`fs-sync`, `fs-platform`, `fs-server`) development with zero reverse crate dependencies and zero `Tokio` coupling.

## Scope & Files

- `crates/fs-core/src/error.rs` — add explicit Stage 5 error variants (e.g., `DecryptionFailed`, `KeyLocked`, `MergeConflict`, `SyncDiverged`) while keeping existing error variants stable.
- `crates/fs-core/src/security.rs` (and `crates/fs-core/src/lib.rs`) — define `CipherSuite` (`XChaCha20Poly1305`, `Aes256Gcm`), `EncryptionScope` (`None`, `DataOnly`, `FullEncryption`), `EncryptionPolicy`, `KeySlotKind` (`Argon2idPassphrase`, `OsKeychain`, `KmsEnvelope`), `KeySlotMeta`, `KdfParams`, `KeyProvider` trait, `KmsProvider` trait, `AuditAction`, `AuditOutcome`, `AuditEvent`, `AuditSink` trait, and `NoopAuditSink`.
- `crates/fs-core/src/profile.rs` — add `supports_full_encryption` and `supports_keychain` flags to `BackendCapabilities` / `FilesystemProfile::SecureWorkspace` validation so requesting mandatory encryption on unencrypted/volatile backends fails closed (`INV-025`).
- `crates/fs-core/src/traits.rs` & `crates/fs-core/src/types.rs` — add Stage 5 merge & sync-staging types/methods (`MergeSessionId`, `MergeConflictKind`, `StagedMergeConflict`, `StagedMergeSession`, `MetadataStore` methods for multi-parent commit publication, merge session CRUD, and `CommitTreeSnapshot`/object lookup helpers needed by `fs-sync`) plus `ChangeFeedFilter` and `ChangeFeedNotice` (`Entry` vs `ResyncRequired`).
- `crates/fs-core/src/version/feed.rs` & `crates/fs-core/src/version/engine.rs` — implement bounded in-process `ChangeFeedHub` (`EVT-001` P1) supporting path-prefix/event-kind subscription filters, lag detection, and `BranchEpoch` rollback `ResyncRequired` emission (`INV-027`, `INV-029`).
- `crates/fs-core/src/platform.rs` (or `crates/fs-core/src/traits.rs`) — define `MountKind` (`LinuxFuse`, `WinFsp`, `MacFuse`, `NfsV3Loopback`), `MountDescriptor`, `DesktopMountCapabilities` so `fs-platform` and `fs-server` share a uniform mount inventory contract.

## Approach

- Keep all new `MetadataStore` / `BackendCapabilities` fields backward-compatible (`#[serde(default)]` or default trait methods) so existing Stage 1–4 stores (`Memory`, `RouteD`, `RouteC`, `DualRegion`, `RedbSingle`) compile cleanly before `T0004`/`T0005` wire store-specific persistence.
- Implement `ChangeFeedHub` using bounded per-subscriber `VecDeque` rings + `parking_lot::Mutex` and non-blocking event fan-out from `VersionEngine::publish_commit` and `VersionEngine::rollback` (no `Tokio` dependency in `fs-core`).

## Dependencies and Coordination

- **Blocked by:** none.
- **Blocks:** `T0002`, `T0005`, `T0007`.
- **Coordination risks:** Touches shared `fs-core` traits; freeze trait signatures here before launching `T0002`, `T0005`, and `T0007` in parallel.

## Acceptance

- [ ] `cargo check --workspace` passes with zero reverse dependencies from `fs-core` onto `fs-crypto`, `fs-sync`, `fs-storage`, `fs-platform`, `fs-image`, or `Tokio` (`ADR-0001`).
- [ ] Unit tests verify `FilesystemProfile::SecureWorkspace` rejects unencrypted/volatile capabilities honestly (`INV-025`).
- [ ] Unit tests verify `ChangeFeedHub` path-prefix filtering, bounded buffer overflow emitting `ResyncRequired`, and `VersionEngine::rollback` emitting `ResyncRequired` (`INV-027`, `INV-029`).
- [ ] Serialization roundtrip tests verify backward compatibility of `BackendCapabilities` and commit/merge types.

## Out of Scope

- Concrete AEAD/Argon2id/Keychain cryptography (`T0002`), Diff/Merge/Sync engines (`T0005`, `T0006`), and OS-level WinFsp/NFSv3/macFUSE mounts (`T0007`).
