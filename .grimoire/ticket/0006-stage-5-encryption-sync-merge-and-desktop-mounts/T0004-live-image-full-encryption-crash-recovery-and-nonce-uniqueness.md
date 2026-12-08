# T0004: Dual-Engine Live Image Full Encryption, Crash Recovery, and Nonce Uniqueness

**Status:** Done
**Track:** Stage 5A (Encryption & Security)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0009](../../adr/0009-freeze-pack-live-image-and-layout-thresholds.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

Both Live Image engines (`DualRegionContainer` and `RedbSingleFileStore`) in `crates/fs-storage` support `FullEncryption` (`SEC-013`, `INV-017`), protecting file contents, sensitive metadata, and temporary staging buffers while guaranteeing crash recovery consistency and strict `(key, nonce)` uniqueness across power-loss restarts.

## Scope & Files

- `crates/fs-storage/Cargo.toml` & `crates/fs-storage/src/live_image/mod.rs` — add `fs-crypto` dependency; expose `LiveImageCryptoConfig` (`EncryptionPolicy`, `KeyProvider`, `AuditSink`) and update `BackendCapabilities::supports_full_encryption` accurately.
- `crates/fs-storage/src/live_image/dual_region.rs` — implement `FullEncryption` for `DualRegionContainer`:
  - Persist `KeySlotTable` + monotonic `(key_epoch, max_committed_nonce_counter)` inside superblock slots;
  - AEAD-encrypt both Region A metadata slot payloads, Region B append-only blob records, and in-flight staging buffers using AAD bound to `(MAGIC_DUAL, key_epoch, slot_or_blob_id, seq)`;
  - On open/recovery after crash, validate the latest intact superblock, atomically bump and `fsync` `key_epoch += 1` before accepting new writes so any torn/unflushed pre-crash Nonce can never collide post-recovery (`INV-017`).
- `crates/fs-storage/src/live_image/redb_single.rs` — implement `FullEncryption` for `RedbSingleFileStore`:
  - Implement an `EncryptedRedbBackend` implementing `redb::StorageBackend` that wraps page reads/writes in fixed-size AEAD-authenticated pages (`4 KiB` logical pages + auth tag + epoch/write-seq header, or page-index-bound envelope) + encrypted file crypto header;
  - Advance `key_epoch` on recovery and encrypt/zeroize staging buffers so `redb` B-tree metadata, directory entries, and inline data are never exposed in plaintext on disk.
- `crates/fs-storage/src/builder.rs` — wire `FilesystemProfile::SecureWorkspace` and `LiveImageCryptoConfig` into storage builder validation (`INV-025`) and emit `AuditEvent`s on unlock/rotation/recovery/failure.

## Approach

- Use domain-separated Nonces `(key_epoch, record_or_page_id, write_seq)` plus immediate `key_epoch` increment persisted with `fsync` during recovery rather than relying on RNG alone, making Nonce collision mathematically impossible even after torn writes or write reordering.
- Keep unencrypted `DualRegionContainer` and `RedbSingleFileStore` open/create paths backward-compatible when `EncryptionScope::None` is selected.

## Dependencies and Coordination

- **Blocked by:** `T0002`.
- **Blocks:** `T0008`.
- **Coordination risks:** Shares `crates/fs-storage` with `T0005`; `T0004` is scoped strictly to `live_image/` and `builder.rs`, leaving `metadata/` untouched.

## Acceptance

- [ ] `cargo test -p fs-storage` passes full read/write/snapshot/branch/rollback/compaction suites on encrypted `DualRegionContainer` and encrypted `RedbSingleFileStore` (`XChaCha20-Poly1305` and `AES-256-GCM`).
- [ ] Fault-injection tests (using `FaultInjectionBackendWrapper` / torn-write & write-reorder harnesses) verify zero durable data loss (`INV-017`), zero partial uncommitted state (`INV-004`), and recovery `key_epoch` bump on both engines.
- [ ] Nonce-uniqueness audit test logs every `(key, nonce)` emitted across multiple crash/reopen/write cycles and asserts zero duplicates.
- [ ] Binary file scan of both encrypted `work.img` files confirms zero plaintext filenames, symlink targets, xattrs, or file contents on disk.

## Out of Scope

- Encrypting Stage 1–2 standalone `RouteD` WAL + `PackSegment` pools beyond Live Image (`work.img`) unless explicitly requested later.
