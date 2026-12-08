# T0002: `crates/fs-crypto` AEAD, Argon2id Key Slots, OS Keychain/KMS, and AuditSink

**Status:** Done
**Track:** Stage 5A (Encryption & Security)
**Sources:** [Spec 0006](../../spec/0006-stage-5-encryption-sync-merge-and-desktop-mounts.md), [ADR-0016](../../adr/0016-stage-5-encryption-sync-merge-and-desktop-mounts.md)

## Outcome

A standalone `crates/fs-crypto` crate implements `XChaCha20-Poly1305` and `AES-256-GCM` AEAD, `Argon2id` password key derivation, multi-slot Master Key management, monotonic epoch-scoped Nonce generation, OS Keychain adapters, a local/file envelope `KmsProvider`, and a tamper-evident BLAKE3-chained `AuditSink`.

## Scope & Files

- `Cargo.toml` & `crates/fs-crypto/Cargo.toml` — add `crates/fs-crypto` to workspace using vetted RustCrypto (`chacha20poly1305`, `aes-gcm`, `argon2`, `zeroize`, `rand_core`) + `keyring` / native OS credential bindings (feature/platform-gated cleanly).
- `crates/fs-crypto/src/aead.rs` — implement `MasterKey` (`ZeroizeOnDrop`), `AeadCipher` (`XChaCha20Poly1305` default + `Aes256Gcm`), explicit AAD domain tags, and `EpochNonceAllocator` ensuring `(key_epoch, counter)` never wraps or repeats within an epoch.
- `crates/fs-crypto/src/slots.rs` — implement `KeySlotTable` (`Argon2id` KDF with default `m=64MiB, t=3, p=4` + configurable test profile), Master Key wrapping/unwrapping, slot add/rotate/revoke, and corrupted-slot rejection.
- `crates/fs-crypto/src/providers.rs` — implement `fs_core::KeyProvider` and `fs_core::KmsProvider`:
  - `PassphraseKeyProvider` (`Argon2id` unlock);
  - `OsKeychainProvider` (`#[cfg(target_os = "windows")]` Credential Manager/DPAPI, `#[cfg(target_os = "macos")]` Security Keychain, `#[cfg(target_os = "linux")]` Secret Service, returning `FsError::CapabilityUnsupported` per `INV-025` when headless/unavailable);
  - `FileEnvelopeKmsProvider` (local KEK-wrapped envelope KMS implementing `KmsProvider` for deterministic tests and pluggable external KMS integration).
- `crates/fs-crypto/src/audit.rs` — implement `JsonlAuditSink` (append-only JSONL with monotonic `seq` + BLAKE3 `prev_hash` chain + `verify_chain()` + bounded in-memory ring buffer for recent queries) and `CompositeAuditSink`.

## Approach

- Never store raw plaintext Master Keys on disk; wrap the Master Key independently in each `KeySlot` using a slot-specific KEK derived from `Argon2id`, OS Keychain secret, or `KmsProvider::unwrap_key`.
- Derive `AES-256-GCM` 96-bit or `XChaCha20-Poly1305` 192-bit Nonces deterministically from `(domain_tag, key_epoch, object_or_page_id, monotonic_seq)` via BLAKE3-keyed KDF or packed counter encoding so epoch bumps guarantee strict Nonce uniqueness across crashes.

## Dependencies and Coordination

- **Blocked by:** `T0001`.
- **Blocks:** `T0003`, `T0004`.
- **Coordination risks:** Shares root `Cargo.toml` edits with `T0005` (`fs-sync`); coordinate workspace member additions cleanly.

## Acceptance

- [ ] `cargo test -p fs-crypto` passes AEAD roundtrip/tamper-rejection tests for both `XChaCha20-Poly1305` and `AES-256-GCM`.
- [ ] Tests verify `KeySlotTable` multi-slot unlock, key rotation (old slot revoked, new slot unlocks same Master Key), wrong-passphrase rejection, and corrupted-slot fail-closed behavior.
- [ ] Tests verify `EpochNonceAllocator` produces zero duplicate nonces across simulated epoch increments and rejects counter exhaustion.
- [ ] Tests verify `OsKeychainProvider` reports `CapabilityUnsupported` honestly in headless/unavailable environments (`INV-025`) and `FileEnvelopeKmsProvider` wraps/unwraps keys cleanly.
- [ ] Tests verify `JsonlAuditSink::verify_chain()` passes on intact audit logs and detects single-byte tampering or deleted entries.

## Out of Scope

- `.pfs` integration (`T0003`), Live Image integration (`T0004`), and cloud vendor KMS SDKs (AWS/GCP/Azure).
